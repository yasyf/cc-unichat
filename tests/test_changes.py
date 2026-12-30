from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from contextlib import suppress
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from click.testing import CliRunner
from spawnllm import _core

from cc_unichat import changes, cli, context, meta, picture, reduce, run, slack, webhook
from cc_unichat.changes import IDLE, VERDICT_LEASE, Approval, Change, Repo, plugin, since
from cc_unichat.daemon import Daemon
from cc_unichat.doc import Doc
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import PROFILES
from cc_unichat.intake import event_of
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Post, Run, State, Wait, until
from cc_unichat.prcard import card
from cc_unichat.spend import BUDGET, DEFAULT
from tests import test_intake
from tests.conftest import SharedChrome
from tests.test_reduce import Story, refusal, routed

H1, H2, H3 = "1" * 40, "2" * 40, "3" * 40
PR = "o/r#7"
APPROVAL = f"{PR}@1111111"
CARD = f"post-{APPROVAL}.6"
COMPARE = Path(__file__).parent / "fixtures/compare"
SCOPED = "Approved if this only touches the new module, not approved if it changes the old one"
MIGRATION = {
    "same_patch": False,
    "commits": ["store each upload's attempt count"],
    "files": [{"file": "db/0042_attempts.sql", "status": "added", "additions": 1, "deletions": 0}],
}
READ = {"title": "fix: the flake", "body": "", "state": "open", "base": "main", "branch": "fix"}
READ |= {"files": ["tests/test_flake.py"], "comments": [], "checks": {}}
TEXT = {"blocks": [{"kind": "text", "text": "That question is stale."}]}
QUESTION = {"title": "Ship it?", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}


def pull(guid: str, head: str, action: str = "synchronize", state: str = "open", number: int = 7) -> dict:
    found = {"guid": guid, "event": "pull_request", "action": action, "numbers": [number], "head": head}
    return found | {"title": "fix: the flake", "body": "", "state": state, "base": "main", "branch": "fix"}


def read(story: Story, head: str = H1, pr: str = PR, **more: object) -> list[Effect]:
    return story("change.read", pr, asked=head, head=head, **READ | more)


def grade(
    story: Story, head: str = H1, kind: str | None = None, verdict: str = "pending", pr: str = PR
) -> list[Effect]:
    return story("change.graded", pr, head=head, read=head, kind=kind, verdict=verdict)


def reported() -> Story:
    story = Story()
    story("owner.said", "C1/1.0", text="fix the flake", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="fix it")
    story("change.reported", PR, run="run-3", head=H1)
    return story


def built(kind: str | None = None, verdict: str = "pending") -> Story:
    story = reported()
    read(story)
    grade(story, kind=kind, verdict=verdict)
    return story


def approved(verdict: str = "green") -> Story:
    story = built(verdict=verdict)
    story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
    return story


def bound(story: Story) -> dict:
    change = story.state[PR]
    return {"tap": change.tap["seq"], "approved": change.approved, "head": change.judging}


def verdict(story: Story, compatible: bool, **facts: object) -> list[Effect]:
    return story("judge.answered", PR, compatible=compatible, **bound(story) | facts)


def quiet(story: Story) -> Story:
    story("run.ended", "run-3", outcome="ok")
    while (run := story.state["lane-a"].run) is not None:
        story("run.ended", run, outcome="ok")
    return story


def enqueues(effects: list[Effect]) -> list[dict]:
    return [dict(effect.data) for effect in effects if effect.kind == "enqueue"]


def test_only_a_pr_a_builders_run_reported_becomes_a_change() -> None:
    story = built()
    assert story.state[PR].ask == "ask-1" and story.state[PR].lane == "lane-a"
    story("github", "o/r", **pull("g1", H3, number=8))
    story("github", "o/r", **pull("g2", H1, action="closed", state="merged", number=9))
    assert not {"o/r#8", "o/r#9"} & story.state.subjects.keys()
    assert story.state[PR].open and story.state[PR].heard == frozenset()

    def report(subject: str, **data: object) -> str | None:
        return refusal(story.state, {"kind": "change.reported", "subject": subject, "data": data})

    why = "o/r#10 can only be reported by a task's run"
    assert report("o/r#10", run="run-2", head=H1) == why
    assert report("o/r#10", run=None, head=H1) == why
    assert report("o/r#10", run="run-3", head=H1) is None
    assert report(PR, run="run-2", ready=False) is None
    assert story.state.defects == {}
    story("change.reported", "o/r#10", run="run-2", head=H1)
    assert "o/r#10" not in story.state.subjects
    assert story.state.defects == {"change.reported:PermissionError": 1}


def test_a_new_change_is_read_then_graded_then_asks_merge_or_hold() -> None:
    story = reported()
    assert story.effects[-1] == Effect("change.read", {"change": PR, "head": H1})
    assert read(story) == [Effect("change.grade", {"change": PR, "head": H1})]
    assert grade(story) == [Effect("publish", {"post": CARD})]
    approval = story.state[APPROVAL]
    assert (approval.wait.owner, approval.change, approval.ask, approval.lane) == (True, PR, "ask-1", "lane-a")
    options = Doc.of(approval.doc).options
    assert ([o.label for o in options.options], options.recommended) == (["Merge", "Hold"], "Merge")
    assert story.state[PR].wait.until == {APPROVAL} and story.state[PR].wait.deadline is not None
    assert PR in story.state["ask-1"].wait.until


def test_a_check_heard_before_the_read_grades_nothing() -> None:
    story = reported()
    check = {"guid": "g1", "event": "check_run", "numbers": [7], "head": H1, "check": {"ci": "success"}}
    assert story("github", "o/r", **check) == []
    story("change.graded", PR, head=H1, read=None, kind="tooling", verdict="green")
    assert story.state[PR].graded is None and story.state[PR].queued is None


def test_a_tap_at_a_head_whose_content_was_never_read_approves_nothing() -> None:
    story = built(verdict="green")
    story("change.reported", PR, head=H2)
    current = f"{PR}@2222222"
    story("decision.answered", current, answer="Merge", head=H2, source="web")
    assert story.state[PR].approved is None and story.state[current].open


def test_a_merge_tap_on_a_change_last_graded_pending_reads_it_again_and_lands_once_green() -> None:
    story = built(verdict="pending")
    effects = story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
    assert Effect("change.read", {"change": PR, "head": H1}) in effects and enqueues(effects) == []
    assert enqueues(grade(story, verdict="green")) == [{"change": PR, "head": H1}]


def test_a_tap_on_an_answered_card_redraws_its_live_posts_so_a_stale_client_sees_the_answer() -> None:
    story = approved()
    story("post.published", CARD, ref="C1/9.0")
    tapped = story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
    assert tapped == [Effect("publish", {"post": CARD, "force": True})]


def test_a_tap_on_a_green_change_enqueues_in_the_same_step_with_no_model_call() -> None:
    story = built(verdict="green")
    effects = story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
    assert enqueues(effects) == [{"change": PR, "head": H1}]
    assert Effect("publish", {"post": CARD}) in effects
    assert Effect("change.read", {"change": PR, "head": H1}) not in effects
    assert "run.start" not in story.kinds(effects) and "judge" not in story.kinds(effects)
    change = story.state[PR]
    assert (change.queued, change.approved, change.tap["source"], change.tap["head"]) == (H1, H1, "slack", H1)


def test_his_approve_alone_never_takes_a_change_past_the_queue() -> None:
    story = approved()
    assert story.state[PR].queued == H1 and story.state[PR].past is None
    story("change.reported", PR, past_queue="users are down")
    bypass = f"{PR}@1111111.past"
    assert story.state[bypass].open and story.state[PR].past is None
    story("decision.answered", bypass, answer="Keep it in the queue", source="slack")
    assert story.state[PR].past is None and story.state[PR].queued == H1


def test_a_past_the_queue_tap_lands_only_the_head_it_saw() -> None:
    story = approved()
    story("change.reported", PR, past_queue="users are down")
    stale = f"{PR}@1111111.past"
    story("github", "o/r", **pull("g9", H2))
    assert not story.state[stale].open
    story("decision.answered", stale, answer="Merge past the queue", source="slack")
    assert story.state[PR].past is None
    story("change.reported", PR, past_queue="still down")
    current = f"{PR}@2222222.past"
    verdict(story, True)
    read(story, H2)
    grade(story, H2, verdict="green")
    assert story.state[PR].queued == H2 and story.state[PR].past is None
    effects = story("decision.answered", current, answer="Merge past the queue", source="slack")
    assert story.state[PR].past == H2 and enqueues(effects) == [{"change": PR, "head": H2}]
    story("decision.undone", current)
    assert story.state[PR].past is None and story.state[current].open


def test_ci_turning_green_after_the_tap_enqueues_in_that_step() -> None:
    story = approved(verdict="pending")
    assert story.state[PR].queued is None
    check = {"guid": "g1", "event": "check_run", "numbers": [7], "head": H1, "check": {"ci": "success"}}
    assert story("github", "o/r", **check) == [Effect("change.grade", {"change": PR, "head": H1})]
    assert enqueues(grade(story, verdict="green")) == [{"change": PR, "head": H1}]


def test_a_tooling_change_gets_no_card_and_enqueues_when_green() -> None:
    story = built(kind="tooling", verdict="green")
    assert enqueues(story.effects) == [{"change": PR, "head": H1}]
    assert APPROVAL not in story.state.subjects
    assert story.state[PR].refused == "Merges without your tap: tooling"


def test_red_ci_keeps_the_approval_and_wakes_the_lane() -> None:
    story = quiet(approved(verdict="pending"))
    assert story.kinds(grade(story, verdict="red")) == ["run.start"]
    assert story.state[PR].approved == H1
    assert enqueues(grade(story, verdict="green")) == [{"change": PR, "head": H1}]


def test_a_held_change_turning_green_wakes_the_lane_once() -> None:
    story = reported()
    story("change.reported", PR, run="run-3", ready=False, why="waiting on CI")
    read(story)
    story = quiet(story)
    assert story.kinds(grade(story)) == []
    assert story.kinds(grade(story, verdict="green")) == ["run.start"]
    story = quiet(story)
    assert story.kinds(grade(story, verdict="green")) == []
    assert story.state[PR].ready is False and story.state[PR].approved is None


def test_a_new_head_after_approval_reads_what_changed_then_asks_whether_it_is_compatible() -> None:
    story = approved()
    effects = story("github", "o/r", **pull("g1", H2))
    assert story.kinds(effects) == ["change.compare", "change.read", "withdraw"]
    assert effects[0].data == {"change": PR, "tap": 7, "approved": H1, "head": H2, "base": "main"}
    assert story.state[PR].wait.deadline == VERDICT_LEASE
    effects = story("change.compared", PR, **bound(story), same_patch=True, commits=[], files=[])
    assert [dict(e.data) for e in effects] == [
        {
            "question": "compatible",
            "about": PR,
            "tap": 7,
            "approved": H1,
            "head": H2,
            "same_patch": True,
            "commits": [],
            "files": [],
        }
    ]
    verdict(story, True)
    assert story.state[PR].approved == H2
    read(story, H2)
    assert enqueues(grade(story, H2, verdict="green")) == [{"change": PR, "head": H2}]


def test_an_incompatible_head_revokes_withdraws_the_old_card_and_re_asks_naming_what_changed() -> None:
    story = approved()
    story("post.published", CARD, ref="C1/9.0")
    story("github", "o/r", **pull("g1", H2))
    read(story, H2)
    grade(story, H2, verdict="green")
    story.state = story.state.put(replace(story.state[PR], home="o/renamed"))
    effects = verdict(story, False, **MIGRATION)
    assert enqueues(effects) == []
    change = story.state[PR]
    assert (change.tap, change.approved, change.approval) == (None, None, f"{PR}@2222222")
    assert change.changed == (
        f"[Changed since your approval](https://github.com/o/renamed/compare/{H1}...{H2}): store each upload's attempt"
        " count. Files: db/0042_attempts.sql (added, +1 -0)"
    )
    assert card(asdict(change), "", None)["body"].startswith(change.changed)
    assert story.state[f"{PR}@2222222"].wait.owner
    assert Effect("publish", {"post": CARD}) in effects and "retract" not in story.kinds(effects)
    assert story.state[APPROVAL].closed == "the PR changed" and not story.state[CARD].gone
    assert Effect("publish", {"post": f"post-{PR}@2222222.{story.state.seq}"}) in effects


def test_a_verdict_on_an_old_head_judges_again_and_a_lost_one_revokes() -> None:
    story = approved()
    story("github", "o/r", **pull("g1", H2))
    story("github", "o/r", **pull("g2", H3))
    effects = verdict(story, True)
    assert story.state[PR].approved == H1
    assert effects[0].data["head"] == H3
    story("deadline.fired", PR, deadline=story.state[PR].wait.deadline)
    assert (story.state[PR].approved, story.state[PR].approval) == (None, f"{PR}@3333333")


def test_a_compare_for_a_head_since_replaced_reads_the_new_head_and_a_stray_one_is_dropped() -> None:
    story = approved()
    story("github", "o/r", **pull("g1", H2))
    story("github", "o/r", **pull("g2", H3))
    effects = story("change.compared", PR, tap=7, approved=H1, head=H2, same_patch=True, commits=[], files=[])
    assert [e.data["head"] for e in effects if e.kind == "change.compare"] == [H3]
    assert story("change.compared", PR, tap=7, approved=H1, head=H2, same_patch=True, commits=[], files=[]) == []


@pytest.mark.parametrize(
    ("head", "facts"),
    [
        ("R", {"same_patch": True, "commits": [], "files": []}),
        (
            "T",
            {
                "same_patch": False,
                "commits": ["fix typo in the retry log message"],
                "files": [{"file": "fixture/retry.py", "status": "added", "additions": 1, "deletions": 1}],
            },
        ),
        (
            "M",
            {
                "same_patch": False,
                "commits": ["store each upload's attempt count"],
                "files": [
                    {
                        "file": "fixture/migrations/0042_upload_attempts.sql",
                        "status": "added",
                        "additions": 1,
                        "deletions": 0,
                    },
                    {"file": "fixture/retry.py", "status": "added", "additions": 2, "deletions": 2},
                ],
            },
        ),
        (
            "B",
            {
                "same_patch": False,
                "commits": [],
                "files": [{"file": "fixture/retry.py", "status": "added", "additions": 8, "deletions": 5}],
            },
        ),
    ],
    ids=["rebased onto a newer base", "a typo fix on top", "a migration on top", "rewritten on a newer base"],
)
def test_what_changed_since_approval_is_read_from_the_prs_own_patch_at_each_head(head: str, facts: dict) -> None:
    then, now = (json.loads((COMPARE / f"{name}.json").read_text()) for name in ("A", head))
    assert since(then, now) == facts


def test_a_patch_that_only_dedents_a_line_is_not_the_same_patch() -> None:
    then = json.loads((COMPARE / "A.json").read_text())
    patch = then["files"][0]["patch"].replace("+        return send(body)", "+    return send(body)")
    assert since(then, {**then, "files": [{**then["files"][0], "patch": patch}]})["same_patch"] is False


def test_a_side_too_large_to_read_whole_makes_no_claim() -> None:
    then = json.loads((COMPARE / "A.json").read_text())
    binary = {**then, "files": [{k: v for k, v in f.items() if k != "patch"} for f in then["files"]]}
    capped = {**then, "files": then["files"] * changes.COMPARED}
    assert since(then, binary) == since(capped, then) == {}


@pytest.mark.anyio
async def test_the_compare_executor_reads_each_heads_own_patch_against_the_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []

    async def gh(*argv: str) -> str:
        asked.append(argv[1])
        return (COMPARE / f"{'A' if argv[1].endswith('...a') else 'T'}.json").read_text()

    monkeypatch.setattr(changes, "gh", gh)
    effect = Effect("change.compare", {"change": PR, "tap": 7, "approved": "a", "head": "t", "base": "main"})
    kind, about, data = await changes.comparing("1.0", effect, built().state)
    assert asked == ["repos/o/r/compare/main...a", "repos/o/r/compare/main...t"]
    assert (kind, about, data["commits"], data["same_patch"]) == (
        "change.compared",
        PR,
        ["fix typo in the retry log message"],
        False,
    )


def test_his_own_words_on_the_card_approve_only_when_the_judge_reads_them_as_approving_the_change() -> None:
    story = built(verdict="green")
    effects = story("decision.answered", APPROVAL, answer=SCOPED, head=H1)
    assert Effect("change.compare", {"change": PR, "base": "main", "tap": 7, "approved": None, "head": H1}) in effects
    effects = story("change.compared", PR, **bound(story), **MIGRATION)
    assert effects[0].data["scope"] == SCOPED and "approved" in effects[0].data
    assert enqueues(verdict(story, True)) == [{"change": PR, "head": H1}]
    assert (story.state[PR].approved, story.state[PR].scope) == (H1, SCOPED)
    story("change.landing", PR, head=H1)
    story("github", "o/r", **pull("g1", H2))
    effects = story("change.compared", PR, **bound(story), **MIGRATION)
    assert effects[0].data["scope"] == SCOPED


def test_his_words_that_do_not_approve_the_change_hold_it_and_tell_the_lane() -> None:
    story = quiet(built(verdict="green"))
    story("decision.answered", APPROVAL, answer=SCOPED, head=H1)
    story("change.compared", PR, **bound(story), **MIGRATION)
    effects = verdict(story, False)
    change = story.state[PR]
    assert (change.approved, change.scope, change.held, change.wait) == (None, "", True, OWNER)
    assert enqueues(effects) == [] and story.state.seq in story.state["lane-a"].pending
    story("github", "o/r", **pull("g1", H2))
    assert story.state[PR].tap is None


def test_undo_before_landing_withdraws_the_enqueue_and_asks_again() -> None:
    story = approved()
    effects = story("decision.undone", APPROVAL)
    assert Effect("withdraw", {"change": PR, "head": H1}) in effects
    change = story.state[PR]
    assert (change.queued, change.tap, change.approved, change.wait.until) == (None, None, None, {APPROVAL})
    assert story.state[APPROVAL].wait.owner


def test_a_landing_that_finishes_after_its_undo_is_withdrawn_again() -> None:
    story = approved()
    story("decision.undone", APPROVAL)
    assert story("change.landing", PR, head=H1) == [Effect("withdraw", {"change": PR, "head": H1})]


def test_a_hold_holds_until_a_new_head_asks_again() -> None:
    story = built(verdict="green")
    story("decision.answered", APPROVAL, answer="Hold", head=H1)
    assert story.state[PR].wait == OWNER and story.state[PR].queued is None
    story("github", "o/r", **pull("g1", H2))
    assert story.state[PR].approval == f"{PR}@2222222" and story.state[f"{PR}@2222222"].open


def test_a_delivery_received_twice_changes_state_once_even_after_a_newer_head() -> None:
    story = approved()
    story("github", "o/r", **pull("g1", H2))
    verdict(story, True)
    story("github", "o/r", **pull("g2", H3))
    before = story.state.subjects
    assert story("github", "o/r", **pull("g1", H2)) == []
    assert story.state.subjects == before and story.state[PR].head == H3


def test_a_merge_closes_the_change_redraws_every_card_naming_it_and_wakes_the_lane() -> None:
    story = quiet(built())
    assert story.state["ask-1"].wait == until(PR, APPROVAL)
    options = {"kind": "options", "options": [{"label": "Now"}, {"label": "Later"}]}
    asked = f"post-{story.state.seq + 1}"
    story("decide", "ask-1", doc={"title": "Ship it?", "blocks": [{"kind": "change", "change": PR}, options]})
    effects = story("github", "o/r", **pull("g1", H1, action="closed", state="merged"))
    assert not story.state[PR].open and not story.state[APPROVAL].open
    assert Effect("publish", {"post": CARD}) in effects and Effect("publish", {"post": asked}) in effects
    assert "run.start" in story.kinds(effects)


def test_a_change_never_enqueues_over_an_untapped_change_below_it() -> None:
    story = approved()
    run = f"run-{story.state.seq + 1}"
    story("task", "ask-1", brief="the next one")
    story("change.reported", "o/r#8", run=run, head=H2)
    read(story, H2, "o/r#8", base="fix", branch="next")
    grade(story, H2, kind="tooling", verdict="green", pr="o/r#8")
    assert story.state["o/r#8"].queued == H2
    story("decision.undone", APPROVAL)
    assert story.state["o/r#8"].queued is None and story.state[PR].queued is None


def test_a_change_not_ready_has_its_card_withdrawn_says_why_and_never_enqueues() -> None:
    story = built(verdict="green")
    story("post.published", CARD, ref="C1/9.0")
    effects = story("change.reported", PR, ready=False, why="Waits for cutover; it deletes old-tree code still in use.")
    assert Effect("publish", {"post": CARD}) in effects and "retract" not in story.kinds(effects)
    assert not story.state[APPROVAL].open and story.state[APPROVAL].closed == "withdrawn" and not story.state[CARD].gone
    assert story.state[PR].refused == "Waits for cutover; it deletes old-tree code still in use."
    assert enqueues(story("decision.answered", APPROVAL, answer="Merge", head=H1)) == []
    assert story("change.reported", PR, ready=True) == []
    assert not story.state[PR].ready and not story.state[APPROVAL].open
    effects = story("change.reported", PR, head=H1, ready=True)
    assert story.state[APPROVAL].open
    new_card = f"post-{APPROVAL}.{story.state.seq}"
    assert effects == [
        Effect("change.read", {"change": PR, "head": H1}),
        Effect("publish", {"post": CARD}),
        Effect("publish", {"post": new_card}),
    ]
    assert story.state[CARD].folded is True and story.state[CARD].cover == new_card and not story.state[CARD].gone


def test_holding_a_queued_change_withdraws_it() -> None:
    story = approved()
    effects = story("change.reported", PR, ready=False, why="Waits for cutover.")
    assert Effect("withdraw", {"change": PR, "head": H1}) in effects
    assert story.state[PR].queued is None


def test_a_failed_landing_wakes_the_lane_and_ready_enqueues_again() -> None:
    story = quiet(approved())
    assert story.kinds(story("change.landing", PR, head=H1, error="evicted")) == ["run.start"]
    assert enqueues(story("change.reported", PR, ready=True)) == [{"change": PR, "head": H1}]


def test_an_idle_ready_change_wakes_the_lane_once_then_rereads_hourly() -> None:
    story = quiet(approved(verdict="pending"))
    assert story.state[PR].wait.deadline == IDLE
    story.at = IDLE
    assert story.kinds(story("deadline.fired", PR, deadline=IDLE)) == ["change.read", "run.start"]
    story.at = 2 * IDLE
    assert story("deadline.fired", PR, deadline=2 * IDLE) == [Effect("change.read", {"change": PR, "head": H1})]
    assert story.state[PR].wait == Wait(deadline=3 * IDLE) and story.state.defects == {}
    quiet(story)("change.reported", PR, run="run-3", head=H1, ready=True)
    story.at = story.state[PR].wait.deadline
    assert "run.start" in story.kinds(story("deadline.fired", PR, deadline=story.at))


def test_a_held_change_rereads_hourly_without_waking_the_lane() -> None:
    story = quiet(built())
    story("change.reported", PR, run="run-3", head=H1, ready=False, why="Rebuilt by another task.")
    for hour in range(1, 4):
        story.at = deadline = story.state[PR].wait.deadline
        assert story("deadline.fired", PR, deadline=deadline) == [Effect("change.read", {"change": PR, "head": H1})]
        assert story.state["lane-a"].run is None, hour
    assert story.state[PR].wait.deadline == story.at + IDLE and story.state.defects == {}


def test_catching_up_reads_every_open_change() -> None:
    story = built()
    assert story("github.missed", "github") == [Effect("change.read", {"change": PR, "head": H1})]
    assert story("host.woke", "host") == [Effect("change.read", {"change": PR, "head": H1})]


def test_a_read_at_a_newer_head_moves_the_change_and_a_stale_one_is_dropped() -> None:
    story = approved()
    story("change.read", PR, asked=H1, **READ | {"head": H2, "files": ["a.py"], "comments": ["LGTM"]})
    assert (story.state[PR].head, story.state[PR].files, story.state[PR].judging) == (H2, ("a.py",), H2)
    before = story.state.subjects
    assert story("change.read", PR, asked=H1, **READ | {"head": H3}) == []
    assert story.state.subjects == before


def test_the_change_carries_the_pr_rows_the_slack_card_reads() -> None:
    change = built().state[PR]
    row = {"url": "https://github.com/o/r/pull/7", "title": "fix: the flake", "body": "", "state": "OPEN"}
    assert change.prs == (row | {"comments": [], "lead": {}, "staging": ""},)
    assert replace(change, status="merged").prs[0]["state"] == "MERGED"


def test_a_review_asking_for_changes_wakes_the_lane() -> None:
    story = quiet(built())
    review = {"login": "bot", "state": "CHANGES_REQUESTED", "head": H1}
    effects = story("github", "o/r", guid="g1", event="pull_request_review", numbers=[7], review=review)
    assert "run.start" in story.kinds(effects) and story.state[PR].reviewed == (review,)


def test_saying_a_decision_is_stale_closes_it_and_redraws_its_cards_withdrawn() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    story("post.published", "post-3", ref="C1/2.0")
    effects = story("say", "ask-1", doc=TEXT, withdraws="dec-3")
    assert Effect("publish", {"post": "post-3"}) in effects and "retract" not in story.kinds(effects)
    assert not story.state["dec-3"].open and story.state["dec-3"].closed is not None and not story.state["post-3"].gone
    assert story.state["ask-1"].wait == until("run-2")
    assert story("decision.undone", "dec-3") == []
    assert story("post.retracted", "post-3") == []


def test_a_card_published_after_it_was_withdrawn_is_redrawn_in_place() -> None:
    story = routed()
    story("decide", "ask-1", doc=QUESTION)
    withdrawn = story("say", "ask-1", doc=TEXT, withdraws="dec-3")
    assert "retract" not in story.kinds(withdrawn)
    assert [e for e in withdrawn if e.data.get("post") == "post-3"] == []
    assert story("post.published", "post-3", ref="C1/2.0") == [Effect("publish", {"post": "post-3"})]
    assert story("post.published", "post-3", ref="C1/2.0") == []
    assert not story.state["post-3"].gone

    story("say", "ask-1", doc=TEXT)
    late = f"post-{story.state.seq}"
    story.state = story.state.put(replace(story.state[late], gone=True))
    assert story("post.published", late, ref="C1/3.0") == [Effect("publish", {"post": late})]
    assert story.state[late].folded is True and not story.state[late].gone
    assert story("post.published", late, ref="C1/3.0") == []


def test_an_approval_card_is_withdrawn_only_by_holding_its_change() -> None:
    story = built()
    assert refusal(story.state, {"kind": "say", "subject": "ask-1", "data": {"doc": TEXT, "withdraws": APPROVAL}}) == (
        "an approval card is withdrawn by holding its change: ccu change PR --hold WHY"
    )
    assert refusal(story.state, {"kind": "say", "subject": "ask-1", "data": {"doc": TEXT}}) is None
    story("say", "ask-1", doc=TEXT, withdraws=APPROVAL)
    assert story.state[APPROVAL].open and story.state.defects == {"say:PermissionError": 1}


class AppRepo(Repo):
    def classify(self, change: Change) -> str | None:
        if change.title.startswith("port:"):
            return "port"
        if change.files and all(path.startswith((".claude/", "tools/")) for path in change.files):
            return "tooling"
        if change.files and all(path.startswith((".github/", "tests/")) for path in change.files):
            return "ci-only"
        return None


def test_a_plugin_subclass_classifies_a_tap_free_change_by_its_paths() -> None:
    change = built().state[PR]
    plugin = AppRepo("o/r", {})
    assert plugin.classify(replace(change, files=(".claude/hooks/x.py",))) == "tooling"
    assert plugin.classify(replace(change, files=("api/src/a.ts",))) is None


def test_the_config_names_each_tap_free_class_and_a_tap_glob_overrides_them() -> None:
    config = {
        "tap": [".claude/unichat/*", "AGENTS.md"],
        "classes": [
            {"name": "port", "title": r"\(port of #(\d+)\)"},
            {"name": "tooling", "paths": [".claude/*", "tools/*"]},
            {"name": "ci-only", "paths": [".github/*", "*_test.go"]},
        ],
    }
    classify, change = Repo("o/r", config).classify, built().state[PR]
    assert classify(replace(change, files=(".claude/hooks/x.py", "tools/ci/main.go"))) == "tooling"
    assert classify(replace(change, files=("go/a_test.go", ".github/ci.yml"))) == "ci-only"
    assert classify(replace(change, files=(".claude/hooks/x.py", "go/a_test.go"))) is None
    assert classify(replace(change, files=(".claude/unichat/plugin.py",))) is None
    assert classify(replace(change, files=("tools/x", "AGENTS.md"))) is None
    port = replace(change, title="Port: a fix (port of #12)", files=("go/a.go",))
    assert classify(replace(port, port_of="o/r#12", faithful=True)) == "port"
    assert classify(replace(port, port_of="o/r#12")) is None
    assert classify(replace(port, port_of="o/r#12", faithful=False)) is None
    assert classify(port) is None
    assert classify(replace(port, port_of="o/r#13")) is None
    assert classify(replace(change, files=("api/src/a.ts",))) is None
    assert classify(replace(change, files=())) is None
    assert Repo("o/r", {"class": "own repository"}).classify(change) == "own repository"


def test_only_the_builders_first_report_marks_a_change_as_a_port() -> None:
    story = reported()
    assert story.state[PR].port_of is None
    story("change.reported", "o/r#8", run="run-3", head=H1, port_of="o/r#12")
    assert story.state["o/r#8"].port_of == "o/r#12"
    story("change.reported", PR, run="run-3", head=H1, port_of="o/r#12")
    assert story.state[PR].port_of is None


def test_the_default_gate_is_green_only_when_every_check_passed() -> None:
    gate = Repo("o/r", {}).gate
    change = built().state[PR]
    assert gate(change) == "pending"
    assert gate(replace(change, checks={"a": "success", "b": "in_progress"})) == "pending"
    assert gate(replace(change, checks={"a": "success", "b": "failure"})) == "red"
    assert gate(replace(change, checks={"a": "success", "b": "skipped"})) == "green"


@pytest.mark.anyio
async def test_the_plugin_loads_from_the_default_branch_so_a_pr_cannot_reclassify_itself(tmp_path: Path) -> None:
    def git(*argv: str) -> None:
        subprocess.run(["git", "-C", str(tmp_path), *argv], check=True, capture_output=True)

    (tmp_path / ".claude/unichat").mkdir(parents=True)
    (tmp_path / ".claude/unichat/config.toml").write_text('plugin = "Strict"\n')
    source = "from cc_unichat.changes import Repo\n\nclass Strict(Repo):\n    def classify(self, change):\n"
    source += "        return {}\n"
    (tmp_path / ".claude/unichat/plugin.py").write_text(source.format("None"))
    git("init", "-q")
    git("add", ".")
    git("-c", "user.email=a@b", "-c", "user.name=a", "commit", "-qm", "plugin")
    git("update-ref", "refs/remotes/origin/HEAD", "HEAD")
    (tmp_path / ".claude/unichat/plugin.py").write_text(source.format("'tooling'"))
    loaded = await plugin("o/r", tmp_path)
    assert type(loaded).__name__ == "Strict" and loaded.clone == tmp_path
    assert loaded.classify(built().state[PR]) is None


@pytest.mark.anyio
async def test_loading_a_repo_whose_config_cannot_be_read_raises_and_one_without_config_loads_base_repo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def init(path: Path, *, config: str | None = None, origin_head: bool = False) -> Path:
        def git(*argv: str) -> None:
            subprocess.run(["git", "-C", str(path), *argv], check=True, capture_output=True)

        path.mkdir()
        (path / "README.md").write_text("hi\n")
        if config is not None:
            (path / ".claude/unichat").mkdir(parents=True)
            (path / ".claude/unichat/config.toml").write_text(config)
        git("init", "-q")
        git("add", ".")
        git("-c", "user.email=a@b", "-c", "user.name=a", "commit", "-qm", "init")
        if origin_head:
            git("update-ref", "refs/remotes/origin/HEAD", "HEAD")
        return path

    monkeypatch.setattr(changes, "REPOS", {})
    no_ref = init(tmp_path / "no-ref", config='cursor_env = "demo"\n')
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[repos]\n"o/no-ref" = {json.dumps(str(no_ref))}\n')
    with pytest.raises(RuntimeError) as raised:
        await changes.load(cfg)
    error = str(raised.value)
    assert error.startswith(f"o/no-ref ({no_ref}): fatal:") and "origin/HEAD" in error
    assert changes.REPOS == {}

    missing = tmp_path / "missing"
    with pytest.raises(RuntimeError) as raised:
        await plugin("o/missing", missing)
    error = str(raised.value)
    assert error.startswith(f"o/missing ({missing}): fatal:") and "cannot change to" in error

    plain = init(tmp_path / "plain", origin_head=True)
    cfg.write_text(f'[repos]\n"o/plain" = {json.dumps(str(plain))}\n')
    await changes.load(cfg)
    loaded = changes.REPOS["o/plain"]
    assert type(loaded) is Repo and loaded.name == "o/plain" and loaded.config == {} and loaded.clone == plain


def test_a_tap_without_the_current_head_approves_nothing_and_redraws_the_card() -> None:
    for head in (None, H2):
        story = built(verdict="green")
        effects = story("decision.answered", APPROVAL, answer="Merge", head=head, source="web")
        assert effects == [Effect("publish", {"post": CARD})] and story.state[APPROVAL].open
        assert (story.state[PR].tap, story.state[PR].approved) == (None, None)
    assert enqueues(story("decision.answered", APPROVAL, answer="Merge", head=H1, source="web")) == [
        {"change": PR, "head": H1}
    ]


def test_a_tap_redelivered_after_its_undo_approves_nothing() -> None:
    story = approved()
    story("change.reported", PR, past_queue="users are down")
    past = f"{PR}@1111111.past"
    for id, label in ((past, "Merge past the queue"), (APPROVAL, json.dumps({"label": "Merge", "head": H1}))):
        tap = test_intake.tapped(f"ccu:{id}:0", label)
        for sent in (tap, test_intake.tapped(f"ccu:{id}:undo"), tap):
            kind, subject, data = event_of(sent, test_intake.OWNER)
            story(kind, subject, **data)
    assert story.state[APPROVAL].open and story.state[past].open
    assert (story.state[PR].approved, story.state[PR].past, story.state[PR].queued) == (None, None, None)


def test_a_verdict_for_an_answer_since_undone_and_replaced_approves_nothing() -> None:
    story = built(verdict="green")
    story("decision.answered", APPROVAL, answer=SCOPED, head=H1)
    first = bound(story)
    story("decision.undone", APPROVAL)
    story("decision.answered", APPROVAL, answer="Approved only if it adds no SQL", head=H1)
    assert story("change.compared", PR, **first, **MIGRATION) == []
    assert story("judge.answered", PR, compatible=True, **first) == []
    assert (story.state[PR].approved, story.state[PR].judging) == (None, H1)
    assert enqueues(verdict(story, True)) == [{"change": PR, "head": H1}]


@pytest.mark.anyio
async def test_an_enqueue_replayed_after_its_undo_lands_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    landed: list[str] = []

    async def land(self: Repo, change: Change) -> None:
        landed.append(change.head)

    monkeypatch.setattr(Repo, "land", land)
    story, effect = approved(), Effect("enqueue", {"change": PR, "head": H1})
    story("decision.undone", APPROVAL)
    outcome = await changes.enqueuing("1.0", effect, story.state)
    assert landed == [] and story(*outcome[:2], **outcome[2]) == []
    story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack")
    assert await changes.enqueuing("2.0", effect, story.state) == ("change.landing", PR, {"head": H1})
    assert landed == [H1]


PORT, SOURCE, SPAN = "o/r#8", "o/old#12", f"main...{H2}"
PORTS = {"classes": [{"name": "port", "title": r"\(port of #(\d+)\)"}]}
SIDES = {"source": {"title": "the fix", "files": []}, "port": {"title": "the fix (port of #12)", "files": []}}


def porting() -> Story:
    story = reported()
    story("change.reported", PORT, run="run-3", head=H2, port_of=SOURCE)
    effects = read(story, H2, PORT, title="fix: the flake (port of #12)")
    assert Effect("change.port", {"change": PORT, "span": SPAN}) in effects
    graded = grade(story, H2, Repo("o/r", PORTS).classify(story.state[PORT]), "green", PORT)
    assert enqueues(graded) == [] and f"{PORT}@2222222" not in story.state.subjects
    return story


def test_a_port_merges_without_his_tap_only_once_the_judge_reads_it_as_its_merged_sources_change() -> None:
    story = porting()
    effects = story("change.matched", PORT, span=SPAN, **SIDES)
    assert effects == [Effect("judge", {"question": "port", "about": PORT, "span": SPAN, **SIDES})]
    effects = story("judge.answered", PORT, question="port", faithful=True, span=SPAN)
    assert effects == [Effect("change.grade", {"change": PORT, "head": H2})]
    kind = Repo("o/r", PORTS).classify(story.state[PORT])
    assert kind == "port" and enqueues(grade(story, H2, kind, "green", PORT)) == [{"change": PORT, "head": H2}]
    story("github", "o/r", **pull("g1", H3, number=8))
    assert Repo("o/r", PORTS).classify(story.state[PORT]) is None
    assert story("judge.answered", PORT, question="port", faithful=True, span=SPAN) == []


def test_retargeting_a_port_drops_its_verdict_class_and_queue_and_checks_it_again_against_the_new_base() -> None:
    story = porting()
    story("change.matched", PORT, span=SPAN, **SIDES)
    story("judge.answered", PORT, question="port", faithful=True, span=SPAN)
    grade(story, H2, "port", "green", PORT)
    assert story.state[PORT].queued == H2
    effects = story("github", "o/r", **pull("g1", H2, action="edited", number=8) | {"base": "release"})
    assert Effect("withdraw", {"change": PORT, "head": H2}) in effects and story.state[PORT].queued is None
    assert Repo("o/r", PORTS).classify(story.state[PORT]) is None
    assert story("judge.answered", PORT, question="port", faithful=True, span=SPAN) == []
    effects = read(story, H2, PORT, title="fix: the flake (port of #12)", base="release")
    assert Effect("change.port", {"change": PORT, "span": f"release...{H2}"}) in effects
    assert enqueues(grade(story, H2, Repo("o/r", PORTS).classify(story.state[PORT]), "green", PORT)) == []


@pytest.mark.parametrize("outcome", ["source unmerged or too large to read", "not the same change", "no verdict"])
def test_a_port_not_tied_to_its_merged_source_waits_for_his_tap(outcome: str) -> None:
    story = porting()
    if outcome == "source unmerged or too large to read":
        story("change.matched", PORT, span=SPAN)
    elif outcome == "not the same change":
        story("change.matched", PORT, span=SPAN, **SIDES)
        story("judge.answered", PORT, question="port", faithful=False, span=SPAN)
    else:
        story("deadline.fired", PORT, deadline=story.state[PORT].wait.deadline)
    assert story.state[f"{PORT}@2222222"].open and story.state[PORT].queued is None
    assert Repo("o/r", PORTS).classify(story.state[PORT]) is None


@pytest.mark.anyio
async def test_the_port_check_reads_the_sources_own_patch_and_sends_none_unmerged_or_past_its_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[tuple[str, ...]] = []
    merged = {"state": "MERGED", "title": "the fix", "baseRefName": "release", "headRefOid": "s"}

    async def gh(*argv: str) -> str:
        asked.append(argv)
        if argv[0] == "pr":
            return json.dumps(merged)
        return (COMPARE / f"{'A' if argv[1].endswith('...s') else 'T'}.json").read_text()

    monkeypatch.setattr(changes, "gh", gh)
    state, effect = porting().state, Effect("change.port", {"change": PORT, "span": SPAN})
    kind, about, data = await changes.matching("1.0", effect, state)
    assert asked[0][:5] == ("pr", "view", "12", "-R", "o/old")
    assert [a[1] for a in asked[1:]] == ["repos/o/old/compare/release...s", f"repos/o/r/compare/main...{H2}"]
    source = json.loads((COMPARE / "A.json").read_text())["files"][0]
    assert (kind, about, data["source"]["files"][0]["patch"]) == ("change.matched", PORT, source["patch"])
    monkeypatch.setattr(changes, "PORTED", 10)
    assert (await changes.matching("2.0", effect, state))[2] == {"span": SPAN}
    merged["state"] = "OPEN"
    assert (await changes.matching("3.0", effect, state))[2] == {"span": SPAN}


def test_a_side_at_githubs_file_cap_or_with_a_file_lacking_patch_text_gets_no_verdict() -> None:
    file = {"filename": "a.py", "status": "modified", "patch": "@@ -1 +1 @@\n-a\n+b"}
    assert changes.patch("t", {"files": [file]}) == {"title": "t", "files": [file]}
    assert changes.patch("t", {"files": [file] * changes.COMPARED}) is None
    assert changes.patch("t", {"files": [file, {**file, "patch": None}]}) is None


def test_the_same_added_line_under_another_condition_is_not_the_same_patch() -> None:
    def side(patch: str) -> dict:
        return {"commits": [], "files": [{"filename": "pay.py", "status": "modified", "patch": patch}]}

    approved = side(
        "@@ -10,3 +10,4 @@ def pay(order):\n     if order.authorized:\n+        charge(order)\n     log(order)"
    )
    moved = side("@@ -10,3 +10,4 @@ def pay(order):\n     if order.refunded:\n+        charge(order)\n     log(order)")
    shifted = side(
        "@@ -14,3 +14,4 @@ def pay(order):\n     if order.authorized:\n+        charge(order)\n     log(order)"
    )
    assert since(approved, moved)["same_patch"] is False
    assert since(approved, shifted)["same_patch"] is True


@pytest.mark.anyio
async def test_a_replayed_enqueue_lands_nothing_once_its_checks_are_no_longer_green(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    landed: list[str] = []

    async def land(self: Repo, change: Change) -> None:
        landed.append(change.head)

    monkeypatch.setattr(Repo, "land", land)
    story, effect = approved(), Effect("enqueue", {"change": PR, "head": H1})
    check = {"guid": "g1", "event": "check_run", "numbers": [7], "head": H1, "check": {"ci": "failure"}}
    story("github", "o/r", **check)
    outcome = await changes.enqueuing("1.0", effect, story.state)
    assert landed == [] and outcome == ("change.landing", PR, {"head": H1, "stale": True})
    story(*outcome[:2], **outcome[2])
    assert story.state[PR].queued is None
    assert Effect("withdraw", {"change": PR, "head": H1}) in approved()(
        "change.graded", PR, head=H1, read=H1, kind=None, verdict="red"
    )


def test_a_reply_under_a_pr_card_answers_it_at_the_head_the_card_shows() -> None:
    story = built()
    story("post.published", CARD, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    reply = {"channel": "C1", "thread": "1800000000.000500"}
    story("github", "o/r", **pull("g5", H2))
    story("owner.said", "https://acme.slack.com/archives/C1/p1800000000000900", text="merge", **reply)
    assert not story.state[APPROVAL].open and story.state[f"{PR}@2222222"].open and story.state[PR].approved is None
    assert story.state[f"ask-{story.state.seq}"].lane == "lane-a"
    story = built()
    story("post.published", CARD, ref="https://acme.slack.com/archives/C1/p1800000000000500")
    story("owner.said", "https://acme.slack.com/archives/C1/p1800000000000900", text="merge", **reply)
    assert story.state[PR].approved == H1 and not story.state[APPROVAL].open


@pytest.mark.anyio
async def test_change_reported_from_a_non_task_run_is_refused_at_the_tool_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def publish(id: str, effect: Effect, state: State) -> Outcome:
        return "post.published", effect.data["post"], {"ref": f"C1/{id}"}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        answers = {"route": {"lane": "lane-a", "channel": "C1"}, "defect": {"cluster": "new"}}
        question = effect.data["question"]
        return "judge.answered", effect.data["about"], {"question": question, **answers[question]}

    executors = {
        "react": noop,
        "publish": publish,
        "judge": judge,
        "run.start": noop,
        "change.read": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-1", {"brief": "open PR", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    operator_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")
    before = daemon.state.seq
    report = ["change", "o/r#10", "--head", H1, "--ready"]
    hold = ["change", "o/r#10", "--hold", "waits for cutover"]

    async with await daemon.listen(tmp_path / "ccu.sock"):
        monkeypatch.setenv("CCU_RUN", owner_run)
        by_owner = await asyncio.to_thread(CliRunner().invoke, cli.main, report)
        assert by_owner.exit_code == 1
        assert by_owner.output.strip() == "Error: o/r#10 can only be reported by a task's run"

        monkeypatch.delenv("CCU_RUN", raising=False)
        no_run = await asyncio.to_thread(CliRunner().invoke, cli.main, report)
        assert no_run.exit_code == 1
        assert no_run.output.strip() == "Error: o/r#10 can only be reported by a task's run"
        assert daemon.state.seq == before and daemon.state.defects == {} and "o/r#10" not in daemon.state.subjects

        monkeypatch.setenv("CCU_RUN", operator_run)
        by_operator = await asyncio.to_thread(CliRunner().invoke, cli.main, report)
        assert by_operator.exit_code == 0 and json.loads(by_operator.output) == {"seq": before + 1}
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert daemon.state["o/r#10"].ask == "ask-1" and daemon.state["o/r#10"].lane == "lane-a"

        monkeypatch.setenv("CCU_RUN", owner_run)
        held = await asyncio.to_thread(CliRunner().invoke, cli.main, hold)
        assert held.exit_code == 0
        assert daemon.state["o/r#10"].ready is False and daemon.state["o/r#10"].why == "waits for cutover"
        assert daemon.state.defects == {}
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.anyio
async def test_ccu_change_normalizes_canonical_pr_urls_to_one_change_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    reads: list[tuple[str, str]] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def read_pr(id: str, effect: Effect, state: State) -> Outcome:
        reads.append((effect.data["change"], effect.data["head"]))
        return "reacted", id, {}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        data = {"question": effect.data["question"], "lane": "lane-a", "channel": "C1"}
        return "judge.answered", effect.data["about"], data

    executors = {
        "react": noop,
        "judge": judge,
        "run.start": noop,
        "change.read": read_pr,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-1", {"brief": "open PR", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    operator_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")
    canonical, url = "yasyf/cc-unichat#291", "https://github.com/yasyf/cc-unichat/pull/291"

    async with await daemon.listen(tmp_path / "ccu.sock"):
        monkeypatch.setenv("CCU_RUN", operator_run)
        for ref in (url, canonical, f"{url}/"):
            res = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", ref, "--head", H1])
            assert res.exit_code == 0, (ref, res.output)
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

        assert [c.id for c in daemon.state.of(Change)] == [canonical]
        record = daemon.state[canonical]
        assert (record.repo, record.number, record.head, record.ready, record.approved, record.marked) == (
            "yasyf/cc-unichat",
            291,
            H1,
            True,
            None,
            None,
        )
        assert reads == [(canonical, H1)]
        assert [e.subject for e in daemon.log.events() if e.kind == "change.reported"] == [canonical] * 3

        shorthand_first = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", "o/r#12", "--head", H2])
        url_second = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", "https://github.com/o/r/pull/12", "--head", H2]
        )
        assert shorthand_first.exit_code == 0 and url_second.exit_code == 0
        assert [c.id for c in daemon.state.of(Change) if c.repo == "o/r"] == ["o/r#12"]
        assert daemon.state["o/r#12"].head == H2 and daemon.state["o/r#12"].ready is True

        monkeypatch.setenv("CCU_RUN", owner_run)
        held = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", "https://github.com/o/r/pull/12", "--hold", "waiting"]
        )
        assert held.exit_code == 0
        assert daemon.state["o/r#12"].ready is False and daemon.state["o/r#12"].why == "waiting"

        monkeypatch.setenv("CCU_RUN", operator_run)
        ported = await asyncio.to_thread(
            CliRunner().invoke,
            cli.main,
            ["change", "https://github.com/o/r/pull/13", "--head", H2, "--port-of", "https://github.com/o/r/pull/12"],
        )
        assert ported.exit_code == 0
        assert daemon.state["o/r#13"].port_of == "o/r#12"

        raw_req = {
            "kind": "change.reported",
            "subject": "https://github.com/o/.github/pull/1/",
            "data": {"run": operator_run, "head": H1, "port_of": "https://github.com/o/r/pull/12/"},
        }
        assert "seq" in daemon.answer(raw_req)
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert daemon.state["o/.github#1"].port_of == "o/r#12"

        seq_before = daemon.state.seq
        bad_refs = (
            "https://github.com/o/r/issues/10",
            "https://github.com/o/r/pull/10/files",
            "https://github.com/o/r/pull/10?w=1",
            "https://github.com/o/r/pull/10#issuecomment-1",
            "https://github.com/o/r/pull/10#999",
            "https://github.com/o/r/pull/0",
            "https://github.com/o/r/pull/007",
            "http://github.com/o/r/pull/10",
            "https://evil.com/o/r/pull/10",
            "https://github.com.evil.com/o/r/pull/10",
            "https://user@github.com/o/r/pull/10",
            "https://github.com/o/../pull/10",
            "https://github.com/o/r/pull/10\n",
            "o/r",
            "o/r#abc",
            "o/r#0",
        )
        for bad in bad_refs:
            cli_bad = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", bad, "--head", H1])
            assert cli_bad.exit_code == 2, (bad, cli_bad.output)
            req = {"kind": "change.reported", "subject": bad, "data": {"run": operator_run, "head": H1}}
            ans_bad = daemon.answer(req)
            assert "refused" in ans_bad and "invalid PR" in ans_bad["refused"], (bad, ans_bad)
            port_req = {
                "kind": "change.reported",
                "subject": "o/r#15",
                "data": {"run": operator_run, "head": H1, "port_of": bad},
            }
            port_bad = daemon.answer(port_req)
            assert "refused" in port_bad and "invalid --port-of" in port_bad["refused"], (bad, port_bad)
        assert daemon.state.seq == seq_before and daemon.state.defects == {}
    if daemon.timer:
        daemon.timer.cancel()


def test_a_pr_card_publishes_at_channel_root_while_normal_replies_keep_the_asks_thread() -> None:
    from cc_unichat import slack

    thread = "https://acme.slack.com/archives/C1/p1700000000000100"
    story = Story()
    story("owner.said", thread, text="fix the flake", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("task", "ask-1", brief="fix it")
    story("change.reported", PR, run="run-3", head=H1)
    read(story)
    grade(story)
    pr_post = next(p for p in story.state.of(Post) if p.about == APPROVAL)
    assert pr_post.to is None and pr_post.broadcast is False
    assert slack.target(pr_post) == ["send", "--channel", "C1"]
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "PR is up."}]})
    assert story.state[f"post-{story.state.seq}"].to == thread
    story("change.reported", PR, past_queue="users are down")
    pq_post = next(p for p in story.state.of(Post) if p.about == f"{PR}@1111111.past")
    assert pq_post.to is None and pq_post.broadcast is False and slack.target(pq_post) == ["send", "--channel", "C1"]


def test_moving_a_changes_head_replaces_its_open_approval_and_withdraws_the_old_one() -> None:
    story = built(verdict="green")
    story("post.published", CARD, ref="C1/9.0")
    effects = story("github", "o/r", **pull("g1", H2))
    current = f"{PR}@2222222"
    assert Effect("publish", {"post": CARD}) in effects and "retract" not in story.kinds(effects)
    assert [a.id for a in story.state.live(Approval)] == [current]
    assert not story.state[APPROVAL].open and story.state[APPROVAL].closed == "the PR changed"
    assert not story.state[CARD].gone
    assert story.state[PR].approval == current and story.state[PR].wait.until == {current}
    live = [p for p in story.state.of(Post) if p.about == current and not p.gone]
    assert len(live) == 1 and Effect("publish", {"post": live[0].id}) in effects
    assert story("decision.answered", APPROVAL, answer="Merge", head=H1, source="slack") == [
        Effect("publish", {"post": CARD, "force": True})
    ]
    story("post.published", live[0].id, ref="C1/10.0")
    effects = story("change.reported", PR, head=H3, ready=False, why="waiting on tests")
    assert Effect("publish", {"post": live[0].id}) in effects and "retract" not in story.kinds(effects)
    assert [a.id for a in story.state.live(Approval)] == []
    assert not story.state[current].open and f"{PR}@3333333" not in story.state.subjects


def test_a_pr_card_recommends_hold_while_red_and_merge_otherwise() -> None:
    story = built(verdict="green")
    assert Doc.of(story.state[APPROVAL].doc).options.recommended == "Merge"
    assert Doc.of(story.state[CARD].doc).options.recommended == "Merge"
    assert card(asdict(story.state[PR]), APPROVAL, Doc.of(story.state[CARD].doc).options)["recommended"] == "Merge"
    story("github", "o/r", **pull("g1", H2))
    current = f"{PR}@2222222"
    post = next(p for p in story.state.of(Post) if p.about == current and not p.gone)
    assert Doc.of(story.state[current].doc).options.recommended == "Merge"
    assert Doc.of(post.doc).options.recommended == "Merge"
    assert card(asdict(story.state[PR]), current, Doc.of(post.doc).options)["recommended"] == "Merge"
    read(story, H2)
    grade(story, H2, verdict="pending")
    assert Doc.of(story.state[current].doc).options.recommended == "Merge"
    assert Doc.of(story.state[post.id].doc).options.recommended == "Merge"
    assert card(asdict(story.state[PR]), current, Doc.of(story.state[post.id].doc).options)["recommended"] == "Merge"
    effects = grade(story, H2, verdict="red")
    assert Effect("publish", {"post": post.id}) in effects
    assert Doc.of(story.state[current].doc).options.recommended == "Hold"
    assert Doc.of(story.state[post.id].doc).options.recommended == "Hold"
    assert card(asdict(story.state[PR]), current, Doc.of(story.state[post.id].doc).options)["recommended"] == "Hold"
    effects = grade(story, H2, verdict="green")
    assert Effect("publish", {"post": post.id}) in effects
    assert Doc.of(story.state[current].doc).options.recommended == "Merge"
    assert Doc.of(story.state[post.id].doc).options.recommended == "Merge"
    assert card(asdict(story.state[PR]), current, Doc.of(story.state[post.id].doc).options)["recommended"] == "Merge"
    effects = grade(story, H2, verdict="red")
    assert Effect("publish", {"post": post.id}) in effects
    assert Doc.of(story.state[current].doc).options.recommended == "Hold"
    assert Doc.of(story.state[post.id].doc).options.recommended == "Hold"
    assert card(asdict(story.state[PR]), current, Doc.of(story.state[post.id].doc).options)["recommended"] == "Hold"


def test_a_head_move_keeps_only_the_asks_lead_and_drops_commit_specific_parts() -> None:
    story = built(verdict="green")
    lead = {
        "headline": "Fix the retry flake",
        "why": "CI times out on the retry test.",
        "what": "Both CI jobs passed at this head.",
        "downstream": "Merges cleanly with the rename in either order.",
    }
    story("change.reported", PR, head=H1, lead=lead)
    assert story.state[PR].lead == lead
    effects = story("github", "o/r", **pull("g1", H2))
    assert story.state[PR].lead == {"headline": lead["headline"], "why": lead["why"]}
    current = f"{PR}@2222222"
    post = next(p for p in story.state.of(Post) if p.about == current and not p.gone)
    assert Effect("publish", {"post": post.id}) in effects
    drawn = card(asdict(story.state[PR]), current, Doc.of(post.doc).options)
    assert drawn["title"] == lead["headline"]
    assert drawn["body"] == f"**Why this exists:** {lead['why']}"
    assert lead["what"] not in drawn["body"] and lead["downstream"] not in drawn["body"]


def test_a_report_with_a_lead_keeps_it_whole_on_a_new_head_and_replaces_it_on_the_same_head() -> None:
    story = built(verdict="green")
    first = {
        "headline": "Fix the retry flake",
        "why": "CI times out on the retry test.",
        "what": "Adds a bounded backoff.",
        "downstream": "No schema change.",
    }
    replaced = {
        "headline": "Fix the retry flake on Python 3.13",
        "why": "CI times out on the retry test.",
        "what": "Switches the helper to monotonic time.",
        "downstream": "None.",
    }
    second = {
        "headline": "Fix the retry flake",
        "why": "CI times out on the retry test.",
        "what": "Rebased onto main with the new retry helper.",
        "downstream": "Safe to merge after the rename.",
    }
    story("change.reported", PR, head=H1, lead=first)
    assert story.state[PR].lead == first
    effects = story("change.reported", PR, head=H1, lead=replaced)
    assert story.state[PR].lead == replaced
    assert Effect("publish", {"post": CARD}) in effects
    drawn = card(asdict(story.state[PR]), APPROVAL, Doc.of(story.state[CARD].doc).options)
    assert drawn["title"] == replaced["headline"] and replaced["what"] in drawn["body"]
    effects = story("change.reported", PR, head=H2, lead=second)
    assert story.state[PR].head == H2 and story.state[PR].lead == second
    current = f"{PR}@2222222"
    post = next(p for p in story.state.of(Post) if p.about == current and not p.gone)
    assert Effect("publish", {"post": post.id}) in effects
    drawn = card(asdict(story.state[PR]), current, Doc.of(post.doc).options)
    assert drawn["title"] == second["headline"]
    assert drawn["body"] == (
        f"**Why this exists:** {second['why']}\n**What changes:** {second['what']}\n"
        f"**Downstream:** {second['downstream']}"
    )


def landing(
    monkeypatch: pytest.MonkeyPatch,
    mergeable: str,
    status: str,
    auto: bool,
    *,
    squash: bool = True,
    rebase: bool = False,
    merge: bool = False,
) -> list[tuple[str, ...]]:
    calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        calls.append(argv)
        if argv[:2] == ("api", "graphql"):
            repo = {"auto": auto, "squash": squash, "rebase": rebase, "merge": merge}
            node = {"mergeable": mergeable, "mergeStateStatus": status, "repository": repo}
            return json.dumps({"data": {"node": node}})
        return ""

    monkeypatch.setattr(changes, "gh", fake_gh)
    return calls


@pytest.mark.anyio
async def test_landing_a_clean_change_merges_it_directly(monkeypatch: pytest.MonkeyPatch) -> None:
    change, calls = approved().state[PR], landing(monkeypatch, "MERGEABLE", "CLEAN", auto=True)
    assert await Repo("o/r", {}).land(change) is None
    assert len(calls) == 2 and calls[0][:2] == ("api", "graphql")
    assert calls[1] == ("pr", "merge", change.url, "--squash", "--match-head-commit", H1)


@pytest.mark.anyio
async def test_landing_a_conflicting_change_merges_nothing_and_says_it_needs_a_rebase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    change, calls = approved().state[PR], landing(monkeypatch, "CONFLICTING", "DIRTY", auto=False)
    assert await Repo("o/r", {}).land(change) == "It conflicts with main and needs a rebase."
    assert not [c for c in calls if c[:2] == ("pr", "merge")]


@pytest.mark.anyio
async def test_a_repo_without_auto_merge_merges_a_green_change_that_is_not_clean_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    change, calls = approved().state[PR], landing(monkeypatch, "MERGEABLE", "BLOCKED", auto=False)
    assert await Repo("o/r", {}).land(change) is None
    assert len(calls) == 2 and calls[0][:2] == ("api", "graphql")
    assert calls[1] == ("pr", "merge", change.url, "--squash", "--match-head-commit", H1)
    landing(monkeypatch, "MERGEABLE", "BEHIND", auto=False)
    assert await Repo("o/r", {}).land(change) == "It is behind main and needs a rebase."


@pytest.mark.anyio
async def test_a_repo_with_auto_merge_enables_it_on_a_change_that_is_not_clean(monkeypatch: pytest.MonkeyPatch) -> None:
    change, calls = approved().state[PR], landing(monkeypatch, "MERGEABLE", "BEHIND", auto=True)
    assert await Repo("o/r", {}).land(change) is None
    assert calls[-1] == ("pr", "merge", change.url, "--auto", "--squash", "--match-head-commit", H1)


@pytest.mark.anyio
async def test_landing_selects_an_allowed_merge_method_when_defaulting(monkeypatch: pytest.MonkeyPatch) -> None:
    change = approved().state[PR]
    calls = landing(monkeypatch, "MERGEABLE", "CLEAN", auto=False, squash=False, rebase=True, merge=False)
    assert await Repo("o/r", {}).land(change) is None
    assert len(calls) == 2 and calls[0][:2] == ("api", "graphql")
    assert calls[1] == ("pr", "merge", change.url, "--rebase", "--match-head-commit", H1)


@pytest.mark.anyio
async def test_landing_raises_gh_errors_without_retrying(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []
    change = approved().state[PR]

    async def fake_gh(*argv: str) -> str:
        calls.append(argv)
        raise RuntimeError(f"gh {' '.join(argv)}: GraphQL: Base branch was modified")

    monkeypatch.setattr(changes, "gh", fake_gh)
    with pytest.raises(RuntimeError, match="Base branch was modified"):
        await Repo("o/r", {}).land(change)
    assert len(calls) == 1


@pytest.mark.anyio
async def test_an_approved_change_that_conflicts_is_held_wakes_its_lane_and_lands_once_rebased(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing(monkeypatch, "CONFLICTING", "DIRTY", auto=False)
    story = quiet(approved())
    outcome = await changes.enqueuing("1.0", Effect("enqueue", {"change": PR, "head": H1}), story.state)
    why = "It conflicts with main and needs a rebase."
    assert outcome == ("change.landing", PR, {"head": H1, "held": why, "holder": changes.CONFLICT})
    effects = story(*outcome[:2], **outcome[2])
    assert story.kinds(effects) == ["run.start"]
    change = story.state[PR]
    assert (change.ready, change.refused, change.queued, change.approved) == (False, why, None, H1)
    assert story("change.reported", PR, head=H2, ready=True) == []
    assert (story.state[PR].head, story.state[PR].ready, story.state[PR].why) == (H1, False, why)
    story("change.reported", PR, head=H2)
    assert (story.state[PR].head, story.state[PR].ready, story.state[PR].why) == (H2, False, why)
    story("change.reported", PR, head=H2, ready=True)
    verdict(story, True)
    read(story, H2)
    assert enqueues(grade(story, H2, verdict="green")) == [{"change": PR, "head": H2}]


def test_a_queued_change_whose_grade_turns_pending_at_the_same_head_stays_queued() -> None:
    story = approved()
    assert story.state[PR].queued == H1
    check = {"guid": "g1", "event": "check_run", "numbers": [7], "head": H1, "check": {"socket": "in_progress"}}
    assert story("github", "o/r", **check) == [Effect("change.grade", {"change": PR, "head": H1})]
    assert grade(story, verdict="pending") == []
    assert story.state[PR].queued == H1
    assert grade(story, verdict="green") == []
    assert story.state[PR].queued == H1


@pytest.mark.parametrize("first", ["green", "pending"])
def test_a_queued_change_that_turns_red_or_moves_head_is_still_withdrawn(first: str) -> None:
    story = approved()
    if first == "pending":
        grade(story, verdict="pending")
    effects = grade(story, verdict="red")
    assert Effect("withdraw", {"change": PR, "head": H1}) in effects
    assert story.state[PR].queued is None

    story = approved()
    if first == "pending":
        grade(story, verdict="pending")
    effects = story("github", "o/r", **pull("g1", H2))
    assert Effect("withdraw", {"change": PR, "head": H1}) in effects
    assert story.state[PR].queued is None


def pulled(
    query: str,
    home: str,
    rollup: list[dict] | None = None,
    files: tuple[str, ...] = (),
    node: str = "PR_7",
    suites: list[dict] | None = None,
) -> str:
    """The GraphQL answer for one pull request, as the change read asks for it."""
    pr = {"id": node, "repository": {"nameWithOwner": home}, "title": "t", "body": "", "state": "OPEN"}
    pr |= {"headRefOid": H1, "baseRefName": "main", "headRefName": "fix", "comments": {"nodes": []}}
    pr |= {"files": {"totalCount": len(files), "nodes": [{"path": f} for f in files]}}
    commit = {
        "checkSuites": {"nodes": suites or []},
        "statusCheckRollup": {"contexts": {"nodes": rollup}} if rollup else None,
    }
    pr |= {"commits": {"nodes": [{"commit": commit}]}}
    return json.dumps({"data": {"pr": pr} if "node(id:" in query else {"r": {"pr": pr}}})


FREE = "yasyf/cc-unichat#201"
ACTIONS = "https://github.com/yasyf/cc-unichat/actions/runs"


@pytest.fixture(autouse=True)
def free_repo_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(PROFILES, "repos", {f"{FREE.split('/')[0]}/*": {"approval": False, "admin_merge": True}})


def rollup_gh(
    monkeypatch: pytest.MonkeyPatch,
    rollup: list[dict],
    jobs: dict[str, object],
    suites: list[dict] | None = None,
) -> list[tuple[str, ...]]:
    calls: list[tuple[str, ...]] = []

    async def fake_gh(*argv: str) -> str:
        calls.append(argv)
        if argv[:2] == ("api", "graphql"):
            if "mergeStateStatus" in argv[-1]:
                repo = {"auto": False, "squash": True, "rebase": False, "merge": False}
                node = {"mergeable": "MERGEABLE", "mergeStateStatus": "BLOCKED", "repository": repo}
                return json.dumps({"data": {"node": node}})
            return pulled(argv[-1], "yasyf/cc-unichat", rollup=rollup, files=("cc_unichat/changes.py",), suites=suites)
        if argv[0] == "api" and "/jobs" in argv[1]:
            run = argv[1].split("/runs/")[1].split("/")[0]
            if isinstance(found := jobs[run], Exception):
                raise found
            return json.dumps(found)
        return "false"

    monkeypatch.setattr(changes, "gh", fake_gh)
    return calls


def free_story() -> Story:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    story("owner.said", "C1/1.0", text="fix it", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    story("task", "ask-2", brief="fix it")
    return story


def failed(name: str, url: str) -> dict:
    return {"name": name, "conclusion": "FAILURE", "status": "COMPLETED", "detailsUrl": url}


async def read_and_grade(story: Story, pr: str = FREE) -> list[Effect]:
    out = await changes.reading("1.0", Effect("change.read", {"change": pr, "head": H1}), story.state)
    story(*out[:2], **out[2])
    out = await changes.grading("2.0", Effect("change.grade", {"change": pr, "head": H1}), story.state)
    return story(*out[:2], **out[2])


@pytest.mark.anyio
async def test_a_no_approval_change_lands_by_admin_on_any_ready_report_at_that_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    calls = rollup_gh(
        monkeypatch, [failed("test (3.13)", f"{ACTIONS}/500/job/5001"), ok], {"500": [{"id": 5001, "steps": []}]}
    )
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    assert enqueues(await read_and_grade(story)) == []
    assert story.state[FREE].checks == {"test (3.13)": "unrun", "Socket": "success"}
    assert (story.state[FREE].kind, story.state[FREE].verdict) == ("no approval", "green")
    assert list(story.state.of(Approval)) == []
    assert enqueues(story("change.reported", FREE, run="run-4", ready=True)) == []
    assert story.state[FREE].marked is None
    assert enqueues(story("change.reported", FREE, run="run-4", head=H1, ready=True)) == [{"change": FREE, "head": H1}]
    assert story.state[FREE].marked == H1
    landed = await changes.enqueuing("3.0", Effect("enqueue", {"change": FREE, "head": H1}), story.state)
    assert landed == ("change.landing", FREE, {"head": H1})
    assert calls[-1] == ("pr", "merge", story.state[FREE].url, "--admin", "--squash", "--match-head-commit", H1)

    story("change.reported", FREE, run="run-4", head=H2)
    assert story.state[FREE].marked == H1 and not changes.landable(story.state, story.state[FREE])


@pytest.mark.anyio
async def test_marking_ready_after_checks_finish_rereads_and_lands_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test = {"name": "test", "conclusion": None, "status": "IN_PROGRESS", "detailsUrl": "https://ci.example/1"}
    rollup = [test]
    rollup_gh(monkeypatch, rollup, {})
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=False, why="Pending CI on this head")
    assert enqueues(await read_and_grade(story)) == [] and story.state[FREE].verdict == "pending"
    rollup[0] = test | {"conclusion": "SUCCESS", "status": "COMPLETED"}
    ready = story("change.reported", FREE, run="run-4", head=H1, ready=True)
    assert Effect("change.read", {"change": FREE, "head": H1}) in ready and enqueues(ready) == []
    assert enqueues(await read_and_grade(story)) == [{"change": FREE, "head": H1}]


@pytest.mark.anyio
async def test_a_push_between_review_and_mark_does_not_land(monkeypatch: pytest.MonkeyPatch) -> None:
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    rollup_gh(monkeypatch, [ok], {})
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    story("github", "yasyf/cc-unichat", **pull("g1", H2, number=201))
    read(story, H2, FREE, checks={"Socket": "success"})
    grade(story, H2, kind="no approval", verdict="green", pr=FREE)
    assert enqueues(story("change.reported", FREE, run="run-4", ready=True)) == []
    assert story.state[FREE].marked is None
    effects = story("change.reported", FREE, run="run-4", head=H1, ready=True)
    assert enqueues(effects) == [] and story.state[FREE].marked is None
    read(story, H2, FREE, checks={"Socket": "success"})
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=FREE)) == []
    assert story.state[FREE].marked is None and not changes.landable(story.state, story.state[FREE])


def test_a_hold_clears_the_mark_so_a_builders_ready_at_the_same_head_does_not_land() -> None:
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    assert enqueues(story("change.reported", FREE, run=lane, head=H1, ready=True)) == [{"change": FREE, "head": H1}]
    assert story.state[FREE].marked == H1
    held = story("change.reported", FREE, run=lane, ready=False, why="late finding")
    assert Effect("withdraw", {"change": FREE, "head": H1}) in held
    assert story.state[FREE].marked is None and story.state[FREE].ready is False
    assert enqueues(story("change.reported", FREE, run="run-4", head=H1, ready=True)) == []
    assert story.state[FREE].marked is None and not changes.landable(story.state, story.state[FREE])
    assert enqueues(story("change.reported", FREE, run=lane, head=H1, ready=True)) == [{"change": FREE, "head": H1}]
    story("change.reported", FREE, run="run-4", ready=False, why="builder hold")
    assert story.state[FREE].marked is None


def test_an_operator_hold_without_a_run_is_lifted_only_by_an_operator_ready() -> None:
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    held = story("change.reported", FREE, run=None, ready=False, why="operator hold")
    assert enqueues(held) == []
    change = story.state[FREE]
    assert (change.ready, change.why, change.holder, change.marked) == (False, "operator hold", None, None)
    assert enqueues(story("change.reported", FREE, run="run-4", head=H1, ready=True)) == []
    change = story.state[FREE]
    assert (change.ready, change.why, change.holder, change.marked) == (False, "operator hold", None, None)
    assert not changes.landable(story.state, change)
    assert enqueues(story("change.reported", FREE, run=None, head=H1, ready=True)) == [{"change": FREE, "head": H1}]
    change = story.state[FREE]
    assert (change.ready, change.why, change.marked, change.queued) == (True, "", H1, H1)


def test_a_finished_builders_hold_passes_to_its_lanes_coordinator_while_a_live_one_binds() -> None:
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    story("change.reported", FREE, run="run-4", ready=False, why="waiting on the exact-head suite")
    assert enqueues(story("change.reported", FREE, run=lane, head=H1, ready=True)) == []
    assert story.state[FREE].holder == "run-4" and not changes.landable(story.state, story.state[FREE])
    story("run.ended", "run-4", outcome="ok")
    assert enqueues(story("change.reported", FREE, run=lane, head=H1, ready=True)) == [{"change": FREE, "head": H1}]
    assert (story.state[FREE].ready, story.state[FREE].why, story.state[FREE].marked) == (True, "", H1)


def test_a_finished_coordinators_hold_is_lifted_by_the_operator_but_not_by_a_builder() -> None:
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    story("change.reported", FREE, run=lane, ready=False, why="late finding")
    story("run.ended", lane, outcome="ok")
    assert enqueues(story("change.reported", FREE, run="run-4", head=H1, ready=True)) == []
    assert story.state[FREE].holder == lane
    assert enqueues(story("change.reported", FREE, run=None, head=H1, ready=True)) == [{"change": FREE, "head": H1}]


@pytest.mark.parametrize(
    ("holder_kind", "end_holder", "releaser_kind"),
    [
        ("builder", False, "builder"),
        ("builder", True, "lane"),
        ("builder", True, "operator"),
        ("lane", False, "lane"),
        ("lane", True, "operator"),
        ("operator", False, "operator"),
    ],
)
def test_stale_or_missing_head_ready_never_moves_or_clears_a_held_change_for_any_caller(
    holder_kind: str, end_holder: bool, releaser_kind: str
) -> None:
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    story("github", "yasyf/cc-unichat", **pull("g-h2", H2, number=201))
    read(story, H2, FREE, checks={"Socket": "success"})
    grade(story, H2, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    runs = {"builder": "run-4", "lane": lane, "operator": None}
    holder_run, releaser = runs[holder_kind], runs[releaser_kind]

    story("change.reported", FREE, run=holder_run, ready=False, why="hold H2")
    if end_holder:
        story("run.ended", holder_run, outcome="ok")
    before = story.state[FREE]
    assert (before.head, before.ready, before.why, before.holder, before.marked, before.queued) == (
        H2,
        False,
        "hold H2",
        holder_run,
        None,
        None,
    )
    assert not changes.landable(story.state, before)

    # Stale H1 ready, missing-head ready, and empty-head ready (even with extra metadata) mutate nothing.
    for bad in (
        {"run": releaser, "head": H1, "ready": True, "lead": {"headline": "stale"}, "past_queue": "urgent"},
        {"run": releaser, "ready": True},
        {"run": releaser, "head": "", "ready": True},
    ):
        assert story("change.reported", FREE, **bad) == []
        assert story.state[FREE] == before
        assert not changes.landable(story.state, story.state[FREE])
        assert story.state.defects == {}

    # When H2 reappears from GitHub/read/grade, the hold is still intact and the change stays unlandable.
    story("github", "yasyf/cc-unichat", **pull("g-h2-again", H2, number=201))
    read(story, H2, FREE, checks={"Socket": "success"})
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=FREE)) == []
    after_reappear = story.state[FREE]
    assert (after_reappear.head, after_reappear.ready, after_reappear.why, after_reappear.holder) == (
        H2,
        False,
        "hold H2",
        holder_run,
    )
    assert not changes.landable(story.state, after_reappear)

    # Valid authorized release explicitly naming current head H2 lifts the hold and enqueues H2.
    assert enqueues(story("change.reported", FREE, run=releaser, head=H2, ready=True)) == [{"change": FREE, "head": H2}]
    released = story.state[FREE]
    assert (released.head, released.ready, released.why, released.holder, released.marked, released.queued) == (
        H2,
        True,
        "",
        None,
        H2,
        H2,
    )
    assert changes.landable(story.state, released) and story.state.defects == {}


def test_hold_authority_preserves_live_finished_operator_cross_lane_and_no_retry_privileges() -> None:
    story = free_story()
    story("owner.said", "C2/1.0", text="other lane work", channel="C2")
    ask_b = f"ask-{story.state.seq}"
    story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")
    lane_a, lane_b = story.state["lane-a"].run, story.state["lane-b"].run
    assert lane_a and lane_b and lane_a != lane_b

    story("change.reported", FREE, run="run-4", head=H1)
    story("github", "yasyf/cc-unichat", **pull("g-h2", H2, number=201))
    read(story, H2, FREE, checks={"Socket": "success"})
    grade(story, H2, kind="no approval", verdict="green", pr=FREE)

    # Live holder binds: lane coordinator, operator, and cross-lane coordinator are all refused at H2 and H1.
    story("change.reported", FREE, run="run-4", ready=False, why="live builder hold")
    held = story.state[FREE]
    for caller in (lane_a, None, lane_b):
        for head in (H1, H2):
            assert story("change.reported", FREE, run=caller, head=head, ready=True) == []
            assert story.state[FREE] == held

    # Builder run ends lost -> retry run starts on the same task, plus a second builder in lane-a.
    story("run.ended", "run-4", outcome="lost")
    retry_run = next(r.id for r in story.state.live(Run) if r.about == story.state["run-4"].about)
    story("task", "ask-2", brief="other builder")
    other_builder = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != retry_run)

    # Neither the retry run, another builder, nor another lane's coordinator can release the ended holder's hold.
    for caller in (retry_run, other_builder, lane_b):
        for head in (H1, H2):
            assert story("change.reported", FREE, run=caller, head=head, ready=True) == []
            assert story.state[FREE] == held

    # Same lane's coordinator releases at H2.
    assert enqueues(story("change.reported", FREE, run=lane_a, head=H2, ready=True)) == [{"change": FREE, "head": H2}]
    assert (story.state[FREE].ready, story.state[FREE].holder, story.state[FREE].marked) == (True, None, H2)

    # Operator-only hold blocks builders, retry runs, same-lane coordinator, and cross-lane coordinator.
    story("change.reported", FREE, run=None, ready=False, why="operator only")
    op_held = story.state[FREE]
    for caller in (lane_a, lane_b, retry_run, other_builder):
        assert story("change.reported", FREE, run=caller, head=H2, ready=True) == []
        assert story.state[FREE] == op_held
    assert enqueues(story("change.reported", FREE, run=None, head=H2, ready=True)) == [{"change": FREE, "head": H2}]
    assert story.state.defects == {"host.lost:remote": 1}


def test_new_head_reporting_stays_separate_from_hold_release_in_both_github_event_orders() -> None:
    # Order 1: GitHub pull_request moves held change H1 -> H2 first, then authorized release at H2 lands it.
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    story("change.reported", FREE, run="run-4", ready=False, why="waiting on H2")
    story("run.ended", "run-4", outcome="ok")

    story("github", "yasyf/cc-unichat", **pull("g-h2", H2, number=201))
    assert (story.state[FREE].head, story.state[FREE].ready, story.state[FREE].why, story.state[FREE].holder) == (
        H2,
        False,
        "waiting on H2",
        "run-4",
    )
    read(story, H2, FREE, checks={"Socket": "success"})
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=FREE)) == []
    assert story("change.reported", FREE, run=lane, head=H1, ready=True) == []
    assert story.state[FREE].head == H2 and not story.state[FREE].ready
    assert enqueues(story("change.reported", FREE, run=lane, head=H2, ready=True)) == [{"change": FREE, "head": H2}]

    # Order 2a: Head-only report moves H1 -> H2 before GitHub while keeping the hold, then read+grade -> release.
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    lane = story.state["lane-a"].run
    story("change.reported", FREE, run="run-4", ready=False, why="waiting on H2")
    assert story("change.reported", FREE, run="run-4", head=H2, ready=True) == []
    assert (story.state[FREE].head, story.state[FREE].ready) == (H1, False)

    moved_effects = story("change.reported", FREE, run="run-4", head=H2)
    assert Effect("change.read", {"change": FREE, "head": H2}) in moved_effects
    assert (story.state[FREE].head, story.state[FREE].ready, story.state[FREE].why, story.state[FREE].holder) == (
        H2,
        False,
        "waiting on H2",
        "run-4",
    )
    story("run.ended", "run-4", outcome="ok")
    assert story("change.reported", FREE, run=lane, head=H1, ready=True) == []
    assert story.state[FREE].head == H2 and not story.state[FREE].ready
    read(story, H2, FREE, checks={"Socket": "success"})
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=FREE)) == []
    assert enqueues(story("change.reported", FREE, run=lane, head=H2, ready=True)) == [{"change": FREE, "head": H2}]
    assert story("github", "yasyf/cc-unichat", **pull("g-h2-late", H2, number=201)) == []
    assert story.state[FREE].queued == H2

    # Order 2b: Separate head-only report H2 -> release at H2 -> GitHub pull_request H2 + read + grade -> enqueues H2.
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    read(story, H1, FREE, checks={"Socket": "success"})
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    story("change.reported", FREE, run="run-4", ready=False, why="waiting on H2")
    story("change.reported", FREE, run="run-4", head=H2)
    assert not story.state[FREE].ready and story.state[FREE].head == H2
    assert enqueues(story("change.reported", FREE, run="run-4", head=H2, ready=True)) == []
    assert (story.state[FREE].ready, story.state[FREE].marked, story.state[FREE].holder) == (True, H2, None)
    story("github", "yasyf/cc-unichat", **pull("g-h2-after", H2, number=201))
    read(story, H2, FREE, checks={"Socket": "success"})
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=FREE)) == [{"change": FREE, "head": H2}]


@pytest.mark.anyio
async def test_cli_refuses_stale_missing_head_and_unauthorized_hold_releases_with_clear_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}

    executors = {
        "react": noop,
        "judge": judge,
        "run.start": noop,
        "change.read": noop,
        "change.grade": noop,
        "enqueue": noop,
        "withdraw": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-2", {"brief": "open PR", "role": "operator"})
    daemon.submit("task", "ask-2", {"brief": "other task", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    op_runs = sorted(r.id for r in daemon.state.of(Run) if r.role == "operator")
    holder_run, other_run = op_runs[0], op_runs[1]

    daemon.submit("change.reported", FREE, {"run": holder_run, "head": H1})
    daemon.submit("github", "yasyf/cc-unichat", pull("g-h2", H2, number=201))
    daemon.submit("change.read", FREE, {"asked": H2, "head": H2, **(READ | {"checks": {"Socket": "success"}})})
    daemon.submit("change.graded", FREE, {"head": H2, "read": H2, "kind": "no approval", "verdict": "green"})
    daemon.submit("change.reported", FREE, {"run": holder_run, "ready": False, "why": "hold H2"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)

    async with await daemon.listen(tmp_path / "ccu.sock"):
        seq_before, snap = daemon.state.seq, daemon.state[FREE]

        async def invoke(run_id: str | None, *args: str) -> object:
            if run_id is None:
                monkeypatch.delenv("CCU_RUN", raising=False)
            else:
                monkeypatch.setenv("CCU_RUN", run_id)
            return await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", FREE, *args])

        # Live holder: missing head and stale H1 are both refused with clear messages.
        missing = await invoke(holder_run, "--ready")
        assert missing.exit_code == 1 and f"--head {H2}" in missing.output
        stale = await invoke(holder_run, "--head", H1, "--ready")
        assert stale.exit_code == 1 and H2 in stale.output and H1 in stale.output

        # While holder is live, coordinator and operator are refused even at H2.
        for caller in (owner_run, None):
            denied = await invoke(caller, "--head", H2, "--ready")
            assert denied.exit_code == 1 and holder_run in denied.output

        assert daemon.state.seq == seq_before and daemon.state[FREE] == snap and daemon.state.defects == {}

        # Once holder ends, other task run is refused, coordinator stale/missing-head refused, coordinator H2 succeeds.
        daemon.submit("run.ended", holder_run, {"outcome": "ok"})
        seq_after_end = daemon.state.seq

        other_denied = await invoke(other_run, "--head", H2, "--ready")
        assert other_denied.exit_code == 1 and "coordinator or the operator" in other_denied.output
        coord_stale = await invoke(owner_run, "--head", H1, "--ready")
        assert coord_stale.exit_code == 1 and H2 in coord_stale.output
        coord_missing = await invoke(owner_run, "--ready")
        assert coord_missing.exit_code == 1 and f"--head {H2}" in coord_missing.output
        assert daemon.state.seq == seq_after_end and daemon.state[FREE] == snap

        ok = await invoke(owner_run, "--head", H2, "--ready")
        assert ok.exit_code == 0 and json.loads(ok.output) == {"seq": seq_after_end + 1}
        assert (daemon.state[FREE].ready, daemon.state[FREE].why, daemon.state[FREE].holder) == (True, "", None)
        assert daemon.state[FREE].marked == H2

        # Operator-only hold refuses coordinator and stale operator, accepts operator at H2.
        held_op = await invoke(None, "--hold", "operator hold")
        assert held_op.exit_code == 0
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        seq_op = daemon.state.seq
        coord_op = await invoke(owner_run, "--head", H2, "--ready")
        assert coord_op.exit_code == 1 and "the operator" in coord_op.output
        op_stale = await invoke(None, "--head", H1, "--ready")
        assert op_stale.exit_code == 1 and H2 in op_stale.output
        assert daemon.state.seq == seq_op and not daemon.state[FREE].ready
        op_ok = await invoke(None, "--head", H2, "--ready")
        assert op_ok.exit_code == 0 and daemon.state[FREE].ready and daemon.state[FREE].marked == H2
        assert daemon.state.defects == {}
    if daemon.timer:
        daemon.timer.cancel()


def test_hold_release_guards_match_on_live_state_saved_reload_and_full_replay(tmp_path: Path) -> None:
    db = tmp_path / "log.db"
    events = Log(db)
    state, now = State(), 1.0

    def step(kind: str, subject: str, data: dict) -> None:
        nonlocal state, now
        now += 1.0
        state, _ = events.append(state, now, kind, subject, data)

    step("budget.configured", BUDGET, DEFAULT)
    step("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    step("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    step("task", "ask-2", {"brief": "fix it"})
    lane = state["lane-a"].run
    step("change.reported", FREE, {"run": "run-4", "head": H1})
    step("github", "yasyf/cc-unichat", pull("g-h2", H2, number=201))
    step("change.read", FREE, {"asked": H2, "head": H2, **(READ | {"checks": {"Socket": "success"}})})
    step("change.graded", FREE, {"head": H2, "read": H2, "kind": "no approval", "verdict": "green"})
    step("change.reported", FREE, {"run": "run-4", "ready": False, "why": "hold H2"})
    step("run.ended", "run-4", {"outcome": "ok"})

    # Historical stale, missing-head, and unauthorized release events in the log must be safe no-ops on replay too.
    step("change.reported", FREE, {"run": lane, "head": H1, "ready": True})
    step("change.reported", FREE, {"run": lane, "ready": True})
    step("change.reported", FREE, {"run": "run-999", "head": H2, "ready": True})
    step("github", "yasyf/cc-unichat", pull("g-h2-reappear", H2, number=201))

    saved_before = Log(db).replay()
    rebuilt_before = Log(db).replay(rebuild=True)
    for st in (state, saved_before, rebuilt_before):
        c = st[FREE]
        assert (c.head, c.ready, c.why, c.holder, c.marked, c.queued) == (H2, False, "hold H2", "run-4", None, None)
        assert not changes.landable(st, c) and st.defects == {}

    step("change.reported", FREE, {"run": lane, "head": H2, "ready": True})
    saved_after = Log(db).replay()
    rebuilt_after = Log(db).replay(rebuild=True)
    for st in (state, saved_after, rebuilt_after):
        c = st[FREE]
        assert (c.head, c.ready, c.why, c.holder, c.marked, c.queued) == (H2, True, "", None, H2, H2)
        assert changes.landable(st, c) and st.defects == {}


@pytest.mark.anyio
async def test_new_conflict_hold_stamps_conflict_holder_and_passes_to_lane_not_operator_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Approval-required repo: new conflict hold stamps CONFLICT, wakes lane, clears on exact rebased head.
    landing(monkeypatch, "CONFLICTING", "DIRTY", auto=False)
    story = quiet(approved())
    story("owner.said", "C2/1.0", text="other lane work", channel="C2")
    ask_b = f"ask-{story.state.seq}"
    story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")
    story("task", "ask-1", brief="other builder")
    other_builder = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-3")

    outcome = await changes.enqueuing("1.0", Effect("enqueue", {"change": PR, "head": H1}), story.state)
    why = "It conflicts with main and needs a rebase."
    assert outcome == ("change.landing", PR, {"head": H1, "held": why, "holder": changes.CONFLICT})
    assert "run.start" in story.kinds(story(*outcome[:2], **outcome[2]))
    lane_a, lane_b = story.state["lane-a"].run, story.state["lane-b"].run
    assert lane_a and lane_b and lane_a != lane_b

    held = story.state[PR]
    assert (held.ready, held.holder, held.why, held.queued, held.marked) == (False, changes.CONFLICT, why, None, None)

    # Cross-lane coordinator, builder, and spoofed sentinel cannot release or take over at request time.
    for caller in (lane_b, other_builder, changes.CONFLICT):
        rel = refusal(
            story.state, {"kind": "change.reported", "subject": PR, "data": {"run": caller, "head": H1, "ready": True}}
        )
        assert rel and "a merge conflict" in rel and "lane-a's coordinator or the operator" in rel and "release" in rel
        assert story("change.reported", PR, run=caller, head=H1, ready=True) == []
        take = refusal(
            story.state,
            {"kind": "change.reported", "subject": PR, "data": {"run": caller, "ready": False, "why": "hijack"}},
        )
        assert (
            take and "a merge conflict" in take and "lane-a's coordinator or the operator" in take and "replace" in take
        )

    # Responsible lane cannot clear with missing head or unreported H2 while still tracked at H1.
    for bad in ({"run": lane_a, "ready": True}, {"run": lane_a, "head": H2, "ready": True}):
        assert refusal(story.state, {"kind": "change.reported", "subject": PR, "data": bad}) is not None
        assert story("change.reported", PR, **bad) == []
        assert (story.state[PR].head, story.state[PR].ready, story.state[PR].holder) == (H1, False, changes.CONFLICT)

    # Legitimate head-only report moves H1 -> H2 while preserving the conflict hold; lane clears on H2.
    assert (
        refusal(story.state, {"kind": "change.reported", "subject": PR, "data": {"run": other_builder, "head": H2}})
        is None
    )
    story("change.reported", PR, run=other_builder, head=H2)
    assert (story.state[PR].head, story.state[PR].ready, story.state[PR].holder) == (H2, False, changes.CONFLICT)
    assert story("change.reported", PR, run=lane_a, head=H1, ready=True) == []
    assert story("change.reported", PR, run=lane_b, head=H2, ready=True) == []
    assert story("change.reported", PR, run=other_builder, head=H2, ready=True) == []
    assert (
        refusal(
            story.state, {"kind": "change.reported", "subject": PR, "data": {"run": lane_a, "head": H2, "ready": True}}
        )
        is None
    )
    story("change.reported", PR, run=lane_a, head=H2, ready=True)
    assert (story.state[PR].ready, story.state[PR].holder, story.state[PR].why) == (True, None, "")
    verdict(story, True)
    read(story, H2)
    assert enqueues(grade(story, H2, verdict="green")) == [{"change": PR, "head": H2}]

    # No-approval repo: new conflict clears marked, lane clears on H2, operator --hold upgrades to operator-only,
    # and saved reload matches full rebuild.
    db = tmp_path / "new-conflict.db"
    events = Log(db)
    state, now = State(), 1.0

    def step(kind: str, subject: str, data: dict) -> None:
        nonlocal state, now
        now += 1.0
        state, _ = events.append(state, now, kind, subject, data)

    step("budget.configured", BUDGET, DEFAULT)
    step("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    step("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    step("task", "ask-2", {"brief": "fix it"})
    lane = state["lane-a"].run
    step("change.reported", FREE, {"run": "run-4", "head": H1})
    step("change.read", FREE, {"asked": H1, "head": H1, **(READ | {"checks": {"Socket": "success"}})})
    step("change.graded", FREE, {"head": H1, "read": H1, "kind": "no approval", "verdict": "green"})
    step("change.reported", FREE, {"run": lane, "head": H1, "ready": True})
    step("change.landing", FREE, {"head": H1, "held": why, "holder": changes.CONFLICT})
    for st in (state, Log(db).replay(), Log(db).replay(rebuild=True)):
        c = st[FREE]
        assert (c.ready, c.holder, c.why, c.marked, c.queued) == (False, changes.CONFLICT, why, None, None)
        assert (
            refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": lane, "head": H1, "ready": True}})
            is None
        )
        assert (
            refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H1, "ready": True}})
            is None
        )
        assert (
            refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": "run-4", "head": H1, "ready": True}}
            )
            is not None
        )
    step("github", "yasyf/cc-unichat", pull("g-h2", H2, number=201))
    step("change.read", FREE, {"asked": H2, "head": H2, **(READ | {"checks": {"Socket": "success"}})})
    step("change.graded", FREE, {"head": H2, "read": H2, "kind": "no approval", "verdict": "green"})
    step("change.reported", FREE, {"run": lane, "head": H2, "ready": True})
    assert (state[FREE].ready, state[FREE].holder, state[FREE].marked, state[FREE].queued) == (True, None, H2, H2)

    # Operator --hold on a new conflict hold upgrades it to operator-only; lane can no longer release or replace.
    step("change.landing", FREE, {"head": H2, "held": why, "holder": changes.CONFLICT})
    step("change.reported", FREE, {"run": None, "ready": False, "why": "operator freeze"})
    for st in (state, Log(db).replay(), Log(db).replay(rebuild=True)):
        c = st[FREE]
        assert (c.ready, c.holder, c.why, c.marked) == (False, None, "operator freeze", None)
        rel = refusal(
            st, {"kind": "change.reported", "subject": FREE, "data": {"run": lane, "head": H2, "ready": True}}
        )
        take = refusal(
            st, {"kind": "change.reported", "subject": FREE, "data": {"run": lane, "ready": False, "why": "rehold"}}
        )
        assert rel and "the operator" in rel and take and "the operator" in take
        assert (
            refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H2, "ready": True}})
            is None
        )


@pytest.mark.anyio
async def test_historical_old_format_conflict_and_successive_holds_match_between_saved_and_rebuilt(
    tmp_path: Path,
) -> None:
    # Fixture 1: Pre-upgrade SQLite DB with OLD-format change.landing (no "holder" field) on a no-approval PR.
    # Saved state persisted before upgrade kept holder=None (operator-only) and marked=H1 unchanged.
    db_old_conflict = tmp_path / "old-conflict.db"
    events = Log(db_old_conflict)
    state, now = State(), 1.0

    def append_ev(ev_log: Log, st: State, t: float, kind: str, subject: str, data: dict) -> tuple[State, float]:
        t += 1.0
        st, _ = ev_log.append(st, t, kind, subject, data)
        return st, t

    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        ("owner.said", "C2/1.0", {"text": "other", "channel": "C2"}),
        ("judge.answered", "ask-4", {"question": "route", "lane": "lane-b", "channel": "C2"}),
        ("task", "ask-2", {"brief": "fix it"}),
    ):
        state, now = append_ev(events, state, now, kind, subject, data)
    lane_a, lane_b = state["lane-a"].run, state["lane-b"].run
    builder = next(r.id for r in state.live(Run) if r.role == "builder")
    for kind, subject, data in (
        ("change.reported", FREE, {"run": builder, "head": H1}),
        ("change.read", FREE, {"asked": H1, "head": H1, **(READ | {"checks": {"Socket": "success"}})}),
        ("change.graded", FREE, {"head": H1, "read": H1, "kind": "no approval", "verdict": "green"}),
        ("change.reported", FREE, {"run": lane_a, "head": H1, "ready": True}),
    ):
        state, now = append_ev(events, state, now, kind, subject, data)
    assert state[FREE].marked == H1 and state[FREE].queued == H1

    # Write OLD-format change.landing event (no "holder") and persist exact pre-upgrade saved subject row.
    why = "It conflicts with main and needs a rebase."
    now += 1.0
    seq = events.db.execute(
        "insert into events values(null,?,?,?,?)",
        (now, "change.landing", FREE, json.dumps({"head": H1, "held": why})),
    ).lastrowid
    pre_upgrade_change = replace(
        state[FREE],
        wait=Wait(deadline=now + IDLE),
        active=now,
        idles=0,
        ready=False,
        why=why,
        queued=None,
        ready_seq=seq,
        holder=None,
        marked=H1,
    )
    pre_upgrade_state = State({**state.subjects, FREE: pre_upgrade_change}, seq, state.defects)
    events.persist(state, pre_upgrade_state, {}, full=True)

    saved_conflict = Log(db_old_conflict).replay()
    rebuilt_conflict = Log(db_old_conflict).replay(rebuild=True)
    for st in (saved_conflict, rebuilt_conflict):
        c = st[FREE]
        assert (c.head, c.ready, c.holder, c.why, c.marked, c.queued, c.ready_seq) == (
            H1,
            False,
            None,
            why,
            H1,
            None,
            seq,
        )
        # Operator-only release and takeover permissions match identically on saved and rebuilt state.
        for caller in (lane_a, lane_b, builder, changes.CONFLICT):
            rel = refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": caller, "head": H1, "ready": True}}
            )
            take = refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": caller, "ready": False, "why": "take"}}
            )
            assert rel and "the operator" in rel and "release" in rel
            assert take and "the operator" in take and "replace" in take
        assert (
            refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": None, "ready": True}}) is not None
        )
        assert (
            refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H1, "ready": True}})
            is None
        )
        assert refusal(st, {"kind": "change.reported", "subject": FREE, "data": {"run": builder, "head": H2}}) is None
    assert saved_conflict[FREE] == rebuilt_conflict[FREE]

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    executors = {"change.read": noop, "enqueue": noop, "withdraw": noop}
    # Verify live Daemon.answer on saved-reload DB vs rebuilt DB agrees on release/takeover/head-only permissions.
    events.db.execute("pragma wal_checkpoint(truncate)")
    db_conflict_saved = tmp_path / "old-conflict-saved.db"
    db_conflict_saved.write_bytes(db_old_conflict.read_bytes())
    db_conflict_rebuilt = tmp_path / "old-conflict-rebuilt.db"
    db_conflict_rebuilt.write_bytes(db_old_conflict.read_bytes())
    Log(db_conflict_rebuilt).replay(rebuild=True)
    for dpath in (db_conflict_saved, db_conflict_rebuilt):
        d = Daemon(Log(dpath), executors, now=lambda: now)
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": lane_a, "head": H1, "ready": True}}
        )
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": lane_a, "ready": False, "why": "hijack"}}
        )
        assert "seq" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": builder, "head": H2}}, local=False
        )
        assert (d.state[FREE].head, d.state[FREE].holder, d.state[FREE].marked) == (H2, None, H1)
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": lane_a, "head": H2, "ready": True}}
        )
        assert "seq" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H2, "ready": True}}
        )
        assert (d.state[FREE].ready, d.state[FREE].holder, d.state[FREE].marked) == (True, None, H2)
        while pending := [t for t in d.running if not t.done()]:
            await asyncio.gather(*pending)
        if d.timer:
            d.timer.cancel()

    # Fixture 2: Pre-upgrade SQLite DB with OLD-format successive holds where first holder ends while second stays live.
    db_holds = tmp_path / "old-successive-holds.db"
    hlog = Log(db_holds)
    hstate, hnow = State(), 1.0
    for kind, subject, data in (
        ("budget.configured", BUDGET, DEFAULT),
        ("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        ("owner.said", "C2/1.0", {"text": "other", "channel": "C2"}),
        ("judge.answered", "ask-4", {"question": "route", "lane": "lane-b", "channel": "C2"}),
        ("task", "ask-2", {"brief": "first builder"}),
        ("task", "ask-2", {"brief": "second builder"}),
    ):
        hstate, hnow = append_ev(hlog, hstate, hnow, kind, subject, data)
    h_lane_a, h_lane_b = hstate["lane-a"].run, hstate["lane-b"].run
    builders = sorted(r.id for r in hstate.live(Run) if r.role == "builder")
    first_holder, second_holder = builders[0], builders[1]
    for kind, subject, data in (
        ("change.reported", FREE, {"run": first_holder, "head": H1}),
        ("change.read", FREE, {"asked": H1, "head": H1, **(READ | {"checks": {"Socket": "success"}})}),
        ("change.graded", FREE, {"head": H1, "read": H1, "kind": "no approval", "verdict": "green"}),
        ("change.reported", FREE, {"run": h_lane_a, "head": H1, "ready": True}),
        ("change.reported", FREE, {"run": first_holder, "ready": False, "why": "first hold"}),
    ):
        hstate, hnow = append_ev(hlog, hstate, hnow, kind, subject, data)

    # Write historical accepted hold replacement by second_holder (OLD format, accepted before upgrade),
    # then end first_holder while second_holder stays live; persist exact pre-upgrade saved state.
    hnow += 1.0
    seq_takeover = hlog.db.execute(
        "insert into events values(null,?,?,?,?)",
        (hnow, "change.reported", FREE, json.dumps({"run": second_holder, "ready": False, "why": "second hold"})),
    ).lastrowid
    held_by_second = replace(
        hstate[FREE],
        wait=Wait(deadline=hnow + IDLE),
        active=hnow,
        idles=0,
        ready=False,
        why="second hold",
        ready_seq=seq_takeover,
        marked=None,
        holder=second_holder,
    )
    hstate = State({**hstate.subjects, FREE: held_by_second}, seq_takeover, hstate.defects)
    hlog.persist(State(), hstate, {}, full=True)
    hstate, hnow = append_ev(hlog, hstate, hnow, "run.ended", first_holder, {"outcome": "ok"})
    assert not hstate[first_holder].open and hstate[second_holder].open

    saved_holds = Log(db_holds).replay()
    rebuilt_holds = Log(db_holds).replay(rebuild=True)
    for st in (saved_holds, rebuilt_holds):
        c = st[FREE]
        assert (c.head, c.ready, c.holder, c.why, c.marked, c.queued, c.ready_seq) == (
            H1,
            False,
            second_holder,
            "second hold",
            None,
            None,
            seq_takeover,
        )
        # Second holder is live, so only second_holder can release; coordinator, operator, first_holder are refused.
        for caller in (h_lane_a, h_lane_b, None, first_holder):
            rel = refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": caller, "head": H1, "ready": True}}
            )
            assert rel and second_holder in rel and "release" in rel
        assert (
            refusal(
                st,
                {"kind": "change.reported", "subject": FREE, "data": {"run": second_holder, "head": H1, "ready": True}},
            )
            is None
        )
        # Request-time takeover by coordinator / first_holder / cross-lane is refused; operator override allowed.
        for caller in (h_lane_a, h_lane_b, first_holder):
            take = refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": caller, "ready": False, "why": "take"}}
            )
            assert take and f"{second_holder} or the operator" in take and "replace" in take
        assert (
            refusal(
                st, {"kind": "change.reported", "subject": FREE, "data": {"run": None, "ready": False, "why": "op"}}
            )
            is None
        )
    assert saved_holds[FREE] == rebuilt_holds[FREE]

    # Verify live Daemon.answer on saved-reload DB vs rebuilt DB agrees on successive-hold permissions too.
    hlog.db.execute("pragma wal_checkpoint(truncate)")
    db_holds_saved = tmp_path / "old-holds-saved.db"
    db_holds_saved.write_bytes(db_holds.read_bytes())
    db_holds_rebuilt = tmp_path / "old-holds-rebuilt.db"
    db_holds_rebuilt.write_bytes(db_holds.read_bytes())
    Log(db_holds_rebuilt).replay(rebuild=True)
    for dpath in (db_holds_saved, db_holds_rebuilt):
        d = Daemon(Log(dpath), executors, now=lambda: hnow)
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": h_lane_a, "head": H1, "ready": True}}
        )
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H1, "ready": True}}
        )
        assert "refused" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": first_holder, "head": H1, "ready": True}},
            local=False,
        )
        assert "seq" in d.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": second_holder, "head": H1, "ready": True}},
            local=False,
        )
        assert (d.state[FREE].ready, d.state[FREE].holder, d.state[FREE].marked) == (True, None, H1)
        while pending := [t for t in d.running if not t.done()]:
            await asyncio.gather(*pending)
        if d.timer:
            d.timer.cancel()


@pytest.mark.anyio
async def test_request_time_refuses_unauthorized_takeovers_and_noop_holds_while_allowing_head_only_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        lane = "lane-a" if effect.data["about"] == "ask-2" else "lane-b"
        channel = "C2" if lane == "lane-b" else "C1"
        return "judge.answered", effect.data["about"], {"question": "route", "lane": lane, "channel": channel}

    executors = {
        "react": noop,
        "judge": judge,
        "run.start": noop,
        "change.read": noop,
        "change.grade": noop,
        "enqueue": noop,
        "withdraw": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), executors)
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("owner.said", "C2/1.0", {"text": "other lane", "channel": "C2"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-2", {"brief": "first", "role": "operator"})
    daemon.submit("task", "ask-2", {"brief": "second", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    lane_a, lane_b = daemon.state["lane-a"].run, daemon.state["lane-b"].run
    op_runs = sorted(r.id for r in daemon.state.of(Run) if r.role == "operator")
    run_a, run_b = op_runs[0], op_runs[1]

    daemon.submit("change.reported", FREE, {"run": run_a, "head": H1})
    daemon.submit("change.read", FREE, {"asked": H1, "head": H1, **(READ | {"checks": {"Socket": "success"}})})
    daemon.submit("change.graded", FREE, {"head": H1, "read": H1, "kind": "no approval", "verdict": "green"})

    # 1. Operator hold: runs cannot take over (including no-op same-why holds and --head + --hold),
    # while legitimate head-only reports succeed and preserve the operator hold.
    ok_op = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": None, "ready": False, "why": "operator freeze"}}
    )
    assert "seq" in ok_op
    seq_op = daemon.state.seq
    for caller in (run_a, run_b, lane_a, lane_b, changes.CONFLICT):
        for payload in (
            {"run": caller, "ready": False, "why": "hijack"},
            {"run": caller, "ready": False, "why": "operator freeze"},  # no-op hold
            {"run": caller, "head": H1, "ready": False, "why": "operator freeze"},
            {"run": caller, "head": H2, "ready": False, "why": "wip H2"},
            {"run": caller, "ready": False},
        ):
            rep = daemon.answer({"kind": "change.reported", "subject": FREE, "data": payload})
            assert "refused" in rep and "the operator" in rep["refused"] and "replace" in rep["refused"]
    assert daemon.state.seq == seq_op
    assert (daemon.state[FREE].head, daemon.state[FREE].ready, daemon.state[FREE].holder, daemon.state[FREE].why) == (
        H1,
        False,
        None,
        "operator freeze",
    )

    # Legitimate head-only report moves H1 -> H2 without disturbing the operator hold.
    head_only = daemon.answer({"kind": "change.reported", "subject": FREE, "data": {"run": run_a, "head": H2}})
    assert "seq" in head_only
    assert (daemon.state[FREE].head, daemon.state[FREE].ready, daemon.state[FREE].holder, daemon.state[FREE].why) == (
        H2,
        False,
        None,
        "operator freeze",
    )
    daemon.submit("change.read", FREE, {"asked": H2, "head": H2, **(READ | {"checks": {"Socket": "success"}})})
    daemon.submit("change.graded", FREE, {"head": H2, "read": H2, "kind": "no approval", "verdict": "green"})
    assert "seq" in daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H2, "ready": True}}
    )

    # 2. Unheld PR: cross-lane run and non-open/spoofed runs cannot place holds or mark ready.
    seq_unheld = daemon.state.seq
    cross_hold = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": lane_b, "ready": False, "why": "cross"}}
    )
    assert "refused" in cross_hold and "outside this run's lane" in cross_hold["refused"]
    spoof_hold = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": changes.CONFLICT, "ready": False, "why": "spoof"}}
    )
    assert "refused" in spoof_hold and "not an open run" in spoof_hold["refused"]
    cross_ready = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": lane_b, "head": H2, "ready": True}}
    )
    assert "refused" in cross_ready and "outside this run's lane" in cross_ready["refused"]
    assert daemon.state.seq == seq_unheld

    # 3. Live run hold: another builder, same-lane coordinator, and cross-lane coordinator are refused for --hold;
    # live holder updating its own hold and operator override both succeed.
    assert "seq" in daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": run_a, "ready": False, "why": "live hold"}}
    )
    seq_live = daemon.state.seq
    for caller in (run_b, lane_a, lane_b):
        rep = daemon.answer(
            {"kind": "change.reported", "subject": FREE, "data": {"run": caller, "ready": False, "why": "takeover"}}
        )
        assert "refused" in rep and f"{run_a} or the operator" in rep["refused"] and "replace" in rep["refused"]
    assert daemon.state.seq == seq_live
    assert "seq" in daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": run_a, "ready": False, "why": "updated live"}}
    )
    assert (daemon.state[FREE].holder, daemon.state[FREE].why) == (run_a, "updated live")

    # 4. Ended run hold: ended holder, other builder, cross-lane coordinator refused for --hold;
    # same-lane coordinator succeeds via CLI and RPC, and operator override succeeds.
    daemon.submit("run.ended", run_a, {"outcome": "ok"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    async with await daemon.listen(tmp_path / "ccu.sock"):
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        seq_ended = daemon.state.seq
        for caller in (run_a, run_b, lane_b):
            monkeypatch.setenv("CCU_RUN", caller)
            res = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", FREE, "--hold", "hijack ended"])
            assert (
                res.exit_code == 1 and "lane-a's coordinator or the operator" in res.output and "replace" in res.output
            )
        assert daemon.state.seq == seq_ended and (daemon.state[FREE].holder, daemon.state[FREE].why) == (
            run_a,
            "updated live",
        )

        # Legitimate head-only CLI report by run_b succeeds without touching ended hold.
        monkeypatch.setenv("CCU_RUN", run_b)
        head_cli = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", FREE, "--head", H3])
        assert head_cli.exit_code == 0 and (daemon.state[FREE].head, daemon.state[FREE].holder) == (H3, run_a)

        # Same-lane coordinator can replace ended hold, and operator can override to operator-only.
        monkeypatch.setenv("CCU_RUN", lane_a)
        coord_hold = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", FREE, "--hold", "lane takes over"]
        )
        assert coord_hold.exit_code == 0 and (daemon.state[FREE].holder, daemon.state[FREE].why) == (
            lane_a,
            "lane takes over",
        )
        monkeypatch.delenv("CCU_RUN", raising=False)
        op_override = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", FREE, "--hold", "operator override"]
        )
        assert op_override.exit_code == 0 and (daemon.state[FREE].holder, daemon.state[FREE].why) == (
            None,
            "operator override",
        )

    # 5. Ended run cannot place a new hold on an unheld PR either.
    assert "seq" in daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H3, "ready": True}}
    )
    ended_new = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": run_a, "ready": False, "why": "zombie"}}
    )
    assert "refused" in ended_new and "not an open run" in ended_new["refused"]
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.anyio
async def test_daemon_validates_ready_and_holds_against_applied_inbox_and_deadlines_without_false_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    clock = {"now": 100.0}

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data.get("source", id), {}

    async def judge(id: str, effect: Effect, state: State) -> Outcome:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}

    executors = {
        "react": noop,
        "judge": judge,
        "run.start": noop,
        "run.follow": noop,
        "run.check": noop,
        "run.stop": noop,
        "host.release": noop,
        "change.read": noop,
        "change.grade": noop,
        "enqueue": noop,
        "withdraw": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), executors, now=lambda: clock["now"])
    daemon.submit("budget.configured", BUDGET, DEFAULT)
    daemon.submit("owner.said", "C1/1.0", {"text": "fix it", "channel": "C1"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    daemon.submit("task", "ask-2", {"brief": "open PR", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    owner_run = next(r.id for r in daemon.state.of(Run) if r.role == "owner")
    holder_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")

    daemon.submit("change.reported", FREE, {"run": holder_run, "head": H1})
    daemon.submit("change.read", FREE, {"asked": H1, "head": H1, **(READ | {"checks": {"Socket": "success"}})})
    daemon.submit("change.graded", FREE, {"head": H1, "read": H1, "kind": "no approval", "verdict": "green"})
    daemon.submit("change.reported", FREE, {"run": holder_run, "ready": False, "why": "hold H1"})
    daemon.submit("run.ended", holder_run, {"outcome": "ok"})

    # Case 1: Unapplied inbox push H1 -> H2 is applied before validating coordinator's stale H1 --ready (CLI + RPC).
    async with await daemon.listen(tmp_path / "ccu.sock"):
        daemon.log.enqueue("github", "yasyf/cc-unichat", pull("g-inbox-h2", H2, number=201))
        monkeypatch.setenv("CCU_RUN", owner_run)
        cli_stale = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", FREE, "--head", H1, "--ready"])
        assert cli_stale.exit_code == 1 and H2 in cli_stale.output and H1 in cli_stale.output
        assert daemon.log.queued() == []
        assert (daemon.state[FREE].head, daemon.state[FREE].ready, daemon.state[FREE].holder) == (H2, False, holder_run)

    # Case 2: Unapplied inbox operator hold is applied before validating coordinator's H2 --ready and --hold takeover.
    daemon.log.enqueue("change.reported", FREE, {"run": None, "ready": False, "why": "inbox operator hold"})
    denied_reply = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H2, "ready": True}}
    )
    assert "refused" in denied_reply and "the operator" in denied_reply["refused"]
    assert daemon.log.queued() == []
    denied_takeover = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "ready": False, "why": "takeover"}}
    )
    assert "refused" in denied_takeover and "the operator" in denied_takeover["refused"]
    assert (daemon.state[FREE].ready, daemon.state[FREE].holder, daemon.state[FREE].why) == (
        False,
        None,
        "inbox operator hold",
    )

    # Operator releases at H2; then test unapplied inbox push on unheld unmarked no-approval PR.
    ok_op = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": None, "head": H2, "ready": True}}
    )
    assert "seq" in ok_op and daemon.state[FREE].ready and daemon.state[FREE].marked == H2
    daemon.log.enqueue("github", "yasyf/cc-unichat", pull("g-inbox-h3", H3, number=201))
    stale_unheld = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H2, "ready": True}}
    )
    assert "refused" in stale_unheld and H3 in stale_unheld["refused"]
    missing_unheld = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "ready": True}}
    )
    assert "refused" in missing_unheld and f"--head {H3}" in missing_unheld["refused"]
    assert (daemon.state[FREE].head, daemon.state[FREE].marked) == (H3, H2)
    mark_h3 = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H3, "ready": True}}
    )
    assert "seq" in mark_h3 and daemon.state[FREE].marked == H3
    # Already-marked no-approval PR still refuses mismatched --head alongside --ready instead of moving unmarked.
    mismatched_marked = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H2, "ready": True}}
    )
    assert "refused" in mismatched_marked and H3 in mismatched_marked["refused"] and H2 in mismatched_marked["refused"]
    assert (daemon.state[FREE].head, daemon.state[FREE].marked) == (H3, H3)

    # Case 3a: Due deadline expires live holder before refusal(), allowing coordinator to release immediately.
    daemon.submit("run.started", owner_run, {"host": "local", "stream": "/tmp/owner.jsonl", "pid": 1})
    clock["now"] += 10.0
    daemon.submit("task", "ask-2", {"brief": "second holder", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    holder2 = next(r.id for r in daemon.state.of(Run) if r.role == "operator" and r.open)
    daemon.submit("change.reported", FREE, {"run": holder2, "ready": False, "why": "hold H3"})
    holder2_deadline = daemon.state[holder2].wait.deadline
    assert holder2_deadline is not None and daemon.state[holder2].open and daemon.state[owner_run].open
    while clock["now"] <= holder2_deadline:
        owner_dl = daemon.state[owner_run].wait.deadline
        if owner_dl is not None and owner_dl <= holder2_deadline:
            clock["now"] = owner_dl
            daemon.submit("run.checked", owner_run, {"ok": True})
        else:
            clock["now"] = holder2_deadline + 1.0
    released_after_expire = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H3, "ready": True}}
    )
    assert "seq" in released_after_expire and not daemon.state[holder2].open and daemon.state[FREE].ready

    # Case 3b: Due deadline expires coordinator before refusal(), preventing false seq on both --ready and --hold.
    daemon.submit("task", "ask-2", {"brief": "third holder", "role": "operator"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    holder3 = next(r.id for r in daemon.state.of(Run) if r.role == "operator" and r.open)
    daemon.submit("change.reported", FREE, {"run": holder3, "ready": False, "why": "hold H3 again"})
    daemon.submit("run.ended", holder3, {"outcome": "ok"})
    for _ in range(reduce.HEARTBEAT_LIMIT - 1):
        clock["now"] = daemon.state[owner_run].wait.deadline
        daemon.drain()
    assert daemon.state[owner_run].open
    clock["now"] = daemon.state[owner_run].wait.deadline + 1.0
    expired_coord = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "head": H3, "ready": True}}
    )
    assert "refused" in expired_coord and not daemon.state[owner_run].open
    expired_hold = daemon.answer(
        {"kind": "change.reported", "subject": FREE, "data": {"run": owner_run, "ready": False, "why": "expired"}}
    )
    assert "refused" in expired_hold
    assert (daemon.state[FREE].ready, daemon.state[FREE].holder) == (False, holder3)
    assert not any(
        e.kind == "change.reported" and e.data.get("run") == owner_run and "ready" in e.data
        for e in daemon.log.events()
        if e.seq > released_after_expire["seq"]
    )

    # Case 4: Closed PR --ready and --hold from operator/coordinator/stale run are refused instead of returning seq.
    daemon.submit("github", "yasyf/cc-unichat", pull("g-merge-free", H3, action="closed", state="merged", number=201))
    assert not daemon.state[FREE].open
    seq_merged = daemon.state.seq
    for caller in (None, holder_run, owner_run):
        for extra in ({"head": H3, "ready": True}, {"ready": False, "why": "closed hold"}):
            closed_reply = daemon.answer({"kind": "change.reported", "subject": FREE, "data": {"run": caller, **extra}})
            assert "refused" in closed_reply
    assert daemon.state.seq == seq_merged
    assert not any(k.startswith(("change.", "effect.failed")) for k in daemon.state.defects)
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.anyio
async def test_a_prs_checks_grade_from_its_own_branchs_newest_runs_past_cancelled_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def check(name: str, conclusion: str, run: int, branch: str, updated: str) -> dict:
        found = {"name": name, "conclusion": conclusion, "status": "COMPLETED", "detailsUrl": f"{ACTIONS}/{run}/job/1"}
        return found | {"checkSuite": {"updatedAt": f"2026-12-28T{updated}Z", "branch": {"name": branch}}}

    web = "test (3.13, web)"
    rollup = [
        check(web, "CANCELLED", 52326126363, "approval-back-to-drive", "15:29:48"),
        check(web, "CANCELLED", 52326126400, "fix", "15:29:50"),
        check(web, "SUCCESS", 52315677496, "fix", "15:36:10"),
        check("browser-check", "SUCCESS", 52315677484, "fix", "14:31:04"),
    ]
    rollup_gh(monkeypatch, rollup, {})
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    assert story.state[FREE].checks == {web: "success", "browser-check": "success"}
    assert story.state[FREE].verdict == "green"


@pytest.mark.anyio
async def test_a_red_check_run_already_recorded_unrun_at_this_head_skips_rereading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    rollup_gh(monkeypatch, [failed("test (3.13)", f"{ACTIONS}/500/job/5001"), ok], {"500": [{"id": 5001, "steps": []}]})
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    await read_and_grade(story)
    assert story.state[FREE].checks["test (3.13)"] == "unrun" and story.state[FREE].fresh is True
    dup = {"guid": "g1", "event": "check_run", "numbers": [201], "head": H1, "check": {"test (3.13)": "failure"}}
    assert story("github", "yasyf/cc-unichat", **dup) == []
    assert story.state[FREE].checks["test (3.13)"] == "unrun" and story.state[FREE].fresh is True
    other = {"guid": "g2", "event": "check_run", "numbers": [201], "head": H1, "check": {"lint": "failure"}}
    assert story("github", "yasyf/cc-unichat", **other) == [Effect("change.read", {"change": FREE, "head": H1})]
    rerun = {"guid": "g3", "event": "check_run", "numbers": [201], "head": H1, "check": {"test (3.13)": "in_progress"}}
    assert story("github", "yasyf/cc-unichat", **rerun) == [Effect("change.grade", {"change": FREE, "head": H1})]
    failed_rerun = {
        "guid": "g4",
        "event": "check_run",
        "numbers": [201],
        "head": H1,
        "check": {"test (3.13)": "failure"},
    }
    assert story("github", "yasyf/cc-unichat", **failed_rerun) == [Effect("change.read", {"change": FREE, "head": H1})]


@pytest.mark.anyio
async def test_unrun_needs_a_stepless_actions_job_on_this_repo_and_a_failure_is_never_hidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rollup = [
        failed("test", f"{ACTIONS}/600/job/6001"),
        failed("test", f"{ACTIONS}/600/job/6002"),
        failed("lint", f"{ACTIONS}/601/job/6011"),
        failed("docs", f"{ACTIONS}/602/job/6021"),
        failed("other", "https://github.com/yasyf/cc-unichat-x/actions/runs/600/job/6002"),
    ]
    jobs = {
        "600": [{"id": 6001, "steps": [{"n": 1}]}, {"id": 6002, "steps": []}],
        "601": [{"id": 6011}],
        "602": RuntimeError("gh: 502"),
    }
    rollup_gh(monkeypatch, rollup, jobs)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    checks = {"test": "failure", "lint": "failure", "docs": "failure", "other": "failure"}
    assert story.state[FREE].checks == checks and story.state[FREE].verdict == "red"
    check = {"guid": "g1", "event": "check_run", "numbers": [201], "head": H1, "check": {"test": "failure"}}
    assert story("github", "yasyf/cc-unichat", **check) == [Effect("change.read", {"change": FREE, "head": H1})]


@pytest.mark.anyio
async def test_an_approval_repo_keeps_its_card_and_its_reason() -> None:
    story = free_story()
    story("change.reported", PR, run="run-4", head=H1)
    read(story, checks={"test (3.13)": "failure", "lint": "success"})
    out = await changes.grading("1.0", Effect("change.grade", {"change": PR, "head": H1}), story.state)
    assert (out[2]["kind"], out[2]["verdict"]) == (None, "red")
    story(*out[:2], **out[2])
    opts = Doc.of(story.state[APPROVAL].doc).options
    assert (opts.recommended, opts.reason) == ("Hold", "test (3.13) failed")
    assert Repo("o/r", {}).gate(replace(story.state[PR], checks={})) == "pending"
    assert Repo("o/r", {}).gate(replace(story.state[PR], checks={"a": "unrun"})) == "pending"


def test_a_start_rereads_each_open_no_approval_change_graded_before_it_had_one() -> None:
    story = free_story()
    for pr in (FREE, PR):
        story("change.reported", pr, run="run-4", head=H1)
        read(story, H1, pr, checks={"ci": "success"})
        grade(story, H1, verdict="green", pr=pr)
    card = story.state[FREE].approval
    assert story.state[card].open
    effects = story("budget.configured", BUDGET, **DEFAULT)
    assert [e for e in effects if e.kind == "change.read"] == [Effect("change.read", {"change": FREE, "head": H1})]
    grade(story, H1, kind="no approval", verdict="green", pr=FREE)
    assert not story.state[card].open and story.state[story.state[PR].approval].open
    assert [e for e in story("budget.configured", BUDGET, **DEFAULT) if e.kind == "change.read"] == []


@pytest.mark.anyio
async def test_spawned_failure_carries_bounded_stderr_and_stdout_tail() -> None:
    code, ok = await changes.spawned(
        sys.executable, "-c", "import sys; sys.stdout.write('x' * 3000); sys.stderr.write('ignored')"
    )
    assert code == 0 and ok == "x" * 3000

    code, out_only = await changes.spawned(
        sys.executable, "-c", "import sys; print('#7 BLOCKED missing review'); sys.exit(1)"
    )
    assert (code, out_only) == (1, "#7 BLOCKED missing review")

    code, err_only = await changes.spawned(
        sys.executable, "-c", "import sys; print('fatal: bad ref', file=sys.stderr); sys.exit(1)"
    )
    assert (code, err_only) == (1, "fatal: bad ref")

    code, both = await changes.spawned(
        sys.executable,
        "-c",
        "import sys; print('stdout reason'); print('stderr reason', file=sys.stderr); sys.exit(1)",
    )
    assert code == 1 and "stderr reason" in both and "stdout reason" in both

    code, big_both = await changes.spawned(
        sys.executable,
        "-c",
        "import sys; sys.stdout.write('a' * 5000 + 'END_OUT'); sys.stderr.write('b' * 5000 + 'END_ERR'); sys.exit(1)",
    )
    assert code == 1 and len(big_both) <= changes.TAIL and "END_ERR" in big_both and "END_OUT" in big_both

    code, big_out = await changes.spawned(
        sys.executable, "-c", "import sys; sys.stdout.write('a' * 5000 + 'END_OUT'); sys.exit(1)"
    )
    assert code == 1 and len(big_out) <= changes.TAIL and big_out.endswith("END_OUT")

    code, non_utf8 = await changes.spawned(
        sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'\\xff\\xfeEND_BIN'); sys.exit(1)"
    )
    assert code == 1 and non_utf8.endswith("END_BIN")


@pytest.mark.anyio
@pytest.mark.own_chrome
async def test_failing_subprocess_executors_carry_command_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def script(name: str, body: str) -> Path:
        path = tmp_path / name
        path.write_text(f"#!{sys.executable}\n{body}\n")
        path.chmod(0o755)
        return path

    queue_script = script("stack-enqueue", "import sys; print('#7 BLOCKED missing pr-reviewer'); sys.exit(1)")

    class QueueRepo(Repo):
        async def land(self, change: Change, admin: bool = False) -> str | None:
            code, said = await changes.spawned(str(queue_script), str(change.number))
            if code:
                raise RuntimeError(f"stack-enqueue {change.number} exited {code}: {said.strip()}")
            return None

    story = approved()
    monkeypatch.setitem(changes.REPOS, "o/r", QueueRepo("o/r", {}))
    outcome = await changes.enqueuing("1.0", Effect("enqueue", {"change": PR, "head": H1}), story.state)
    assert outcome[:2] == ("change.landing", PR)
    assert "#7 BLOCKED missing pr-reviewer" in outcome[2]["error"]

    with pytest.raises(RuntimeError, match="stdout from run.output"):
        await run.output(sys.executable, "-c", "import sys; print('stdout from run.output'); sys.exit(2)")

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    for name, msg in (("cc-slack", "slack stdout fail"), ("cci", "cci stdout fail"), ("git", "git stdout fail")):
        p = fake_bin / name
        p.write_text(f"#!{sys.executable}\nimport sys; print({msg!r}); sys.exit(1)\n")
        p.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ['PATH']}")

    with pytest.raises(slack.SlackError, match="slack stdout fail"):
        await slack.cc_slack("send", "--channel", "C1", "--text", "hi")

    with pytest.raises(RuntimeError, match="cci stdout fail"):
        told = {"about": "ask-1", "lane": "lane-meta", "kind": "owner", "text": "hi", "mail": "ccu-ask-1"}
        told |= {"operator": "operator@ccu-ask-1"}
        await meta.tell("1.0", Effect("operator.tell", told), State())
    lane = {"about": "run-1", "lane": "lane-a", "text": "hi", "to": "stall-fx", "mail": "ccu-ask-1"}
    refused = {"text": "cci did not deliver to stall-fx: cci stdout fail"}
    assert await meta.tell("1.0", Effect("operator.tell", lane), State()) == ("operator.told", "run-1", refused)

    with pytest.raises(RuntimeError, match="git stdout fail"):
        await context.git(tmp_path, "status")

    chrome_body = (
        "import sys; sys.stdout.write('x' * 4000 + 'CHROME_OUT'); "
        "sys.stderr.write('y' * 4000 + 'CHROME_ERR'); sys.exit(1)"
    )
    fake_chrome = script("chrome", chrome_body)
    monkeypatch.setenv("CHROME", str(fake_chrome))
    with pytest.raises(picture.PictureError) as exc:
        await picture.capture("http://127.0.0.1/test", tmp_path / "profile")
    assert len(str(exc.value)) <= changes.TAIL and "CHROME_ERR" in str(exc.value) and "CHROME_OUT" in str(exc.value)


@pytest.mark.anyio
@pytest.mark.own_chrome
async def test_chrome_gets_its_devtools_pipes_on_fds_3_and_4_after_spawnllms_core_has_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    request.addfinalizer(_core.reset)
    _core.dispatch("capabilities")
    fake_chrome = tmp_path / "chrome"
    fake_chrome.write_text(
        f"#!{sys.executable}\nimport json, os\n"
        "heard = json.loads(os.read(3, 65536).split(b'\\0')[0])['method']\n"
        "os.write(4, json.dumps({'id': 1, 'error': {'message': f'heard {heard} on fd 3'}}).encode() + b'\\0')\n"
    )
    fake_chrome.chmod(0o755)
    monkeypatch.setenv("CHROME", str(fake_chrome))
    with pytest.raises(picture.PictureError, match="^heard Target.createTarget on fd 3$"):
        await picture.capture("http://127.0.0.1/test", tmp_path / "profile")


@pytest.mark.anyio
@pytest.mark.own_chrome
async def test_shared_chrome_close_kills_and_reaps_browser_that_hangs_on_browser_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file, heard_file = tmp_path / "chrome.pid", tmp_path / "heard.txt"
    fake_chrome = tmp_path / "chrome"
    fake_chrome.write_text(
        f"#!{sys.executable}\n"
        "import json, os, threading\n"
        "from pathlib import Path\n"
        f"Path({str(pid_file)!r}).write_text(str(os.getpid()))\n"
        "buf = bytearray()\n"
        "def read_msg():\n"
        "    while (end := buf.find(0)) < 0:\n"
        "        chunk = os.read(3, 65536)\n"
        "        if not chunk:\n"
        "            raise SystemExit(1)\n"
        "        buf.extend(chunk)\n"
        "    msg = json.loads(buf[:end])\n"
        "    del buf[: end + 1]\n"
        "    return msg\n"
        "ready = read_msg()\n"
        "os.write(4, json.dumps({'id': ready['id'], 'result': {}}).encode() + b'\\0')\n"
        "close = read_msg()\n"
        f"Path({str(heard_file)!r}).write_text(close['method'])\n"
        "threading.Event().wait()\n"
    )
    fake_chrome.chmod(0o755)
    monkeypatch.setenv("CHROME", str(fake_chrome))

    chrome = SharedChrome(picture.capture, tmp_path / "profile", grace=0.3, timeout=5)
    try:
        devtools = await chrome.started()
        await chrome.on(devtools.call("Test.ready"))
    finally:
        chrome.close()

    assert heard_file.read_text() == "Browser.close"
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid_file.read_text()), 0)
    assert not chrome.thread.is_alive() and chrome.loop.is_closed()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("case", "stdout"),
    [
        ("not-queued-token", "#7 NOT_QUEUED"),
        ("not-queued-words", "PR #7 is not queued"),
        ("not-in-queue", "PR #7 is not in queue"),
        ("not-in-the-queue", "PR #7 is not in the queue"),
    ],
)
async def test_withdraw_of_a_never_queued_pr_succeeds_without_error_or_defect(
    case: str, stdout: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = tmp_path / f"dequeue-{case}"
    script.write_text(f"#!{sys.executable}\nimport sys; print({stdout!r}); sys.exit(1)\n")
    script.chmod(0o755)

    class QueueRepo(Repo):
        async def withdraw(self, change: Change) -> None:
            code, said = await changes.spawned(str(script), "--dequeue", str(change.number))
            if code:
                raise RuntimeError(f"stack-enqueue --dequeue {change.number} exited {code}: {said.strip()}")

    story = quiet(approved())
    monkeypatch.setitem(changes.REPOS, "o/r", QueueRepo("o/r", {}))
    outcome = await changes.enqueuing("1.0", Effect("withdraw", {"change": PR, "head": H1}), story.state)
    assert outcome == ("change.withdrawn", PR, {"head": H1})
    assert story(*outcome[:2], **outcome[2]) == []
    assert story.state.defects == {}


@pytest.mark.anyio
async def test_withdraw_still_reports_real_errors_and_enqueue_never_ignores_not_queued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_fail = tmp_path / "dequeue-real-fail"
    real_fail.write_text(f"#!{sys.executable}\nimport sys; print('#7 BLOCKED Trunk indexed aaa'); sys.exit(1)\n")
    real_fail.chmod(0o755)

    not_queued = tmp_path / "enqueue-not-queued"
    not_queued.write_text(f"#!{sys.executable}\nimport sys; print('#7 NOT_QUEUED'); sys.exit(1)\n")
    not_queued.chmod(0o755)

    class QueueRepo(Repo):
        async def land(self, change: Change, admin: bool = False) -> str | None:
            code, said = await changes.spawned(str(not_queued), str(change.number))
            if code:
                raise RuntimeError(f"stack-enqueue {change.number} exited {code}: {said.strip()}")
            return None

        async def withdraw(self, change: Change) -> None:
            code, said = await changes.spawned(str(real_fail), "--dequeue", str(change.number))
            if code:
                raise RuntimeError(f"stack-enqueue --dequeue {change.number} exited {code}: {said.strip()}")

    story = quiet(approved())
    monkeypatch.setitem(changes.REPOS, "o/r", QueueRepo("o/r", {}))

    withdrawn = await changes.enqueuing("1.0", Effect("withdraw", {"change": PR, "head": H1}), story.state)
    assert withdrawn[:2] == ("change.withdrawn", PR) and "#7 BLOCKED Trunk indexed aaa" in withdrawn[2]["error"]

    landed = await changes.enqueuing("2.0", Effect("enqueue", {"change": PR, "head": H1}), story.state)
    assert landed[:2] == ("change.landing", PR) and "#7 NOT_QUEUED" in landed[2]["error"]

    async def fake_gh(*argv: str) -> str:
        raise RuntimeError(f"gh {' '.join(argv)}: GraphQL: Pull request Auto merge is not allowed for this repository")

    monkeypatch.setattr(changes, "gh", fake_gh)
    monkeypatch.setitem(changes.REPOS, "o/r", Repo("o/r", {}))
    assert await changes.enqueuing("3.0", Effect("withdraw", {"change": PR, "head": H1}), story.state) == (
        "change.withdrawn",
        PR,
        {"head": H1},
    )

    class MissingExecRepo(Repo):
        async def withdraw(self, change: Change) -> None:
            await changes.spawned(str(tmp_path / "missing-not-queued-bin"))

    monkeypatch.setitem(changes.REPOS, "o/r", MissingExecRepo("o/r", {}))
    missing = await changes.enqueuing("4.0", Effect("withdraw", {"change": PR, "head": H1}), story.state)
    assert missing[:2] == ("change.withdrawn", PR) and "FileNotFoundError" in missing[2]["error"]


def test_an_open_card_rereads_its_change_hourly_so_a_merge_outside_the_card_clears_it() -> None:
    story = quiet(built())
    story("post.published", CARD, ref="C1/9.0")
    assert story.state[APPROVAL].open and story.state[PR].wait.deadline is not None
    story.at = deadline = story.state[PR].wait.deadline
    assert story("deadline.fired", PR, deadline=deadline) == [Effect("change.read", {"change": PR, "head": H1})]
    assert story.state[PR].idles == 0 and story.state.defects == {}
    effects = read(story, state="merged")
    assert Effect("publish", {"post": CARD}) in effects and story.state.defects == {}
    assert not story.state[APPROVAL].open and not story.state[PR].open


@pytest.mark.anyio
async def test_a_merged_change_with_missed_closure_closes_once_and_ignores_late_notices(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    other = "yasyf/cc-unichat#202"
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    calls = rollup_gh(monkeypatch, [ok], {})
    base_gh, merged = changes.gh, False

    async def fake_gh(*argv: str) -> str:
        out = await base_gh(*argv)
        return out.replace('"state": "OPEN"', '"state": "MERGED"', 1) if merged else out

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    assert enqueues(await read_and_grade(story)) == []
    assert enqueues(story("change.reported", FREE, run="run-4", head=H1, ready=True)) == [{"change": FREE, "head": H1}]

    story.at = 10.0
    story("change.reported", other, run="run-4", head=H2)
    read(story, H2, other, node="PR_202", home="yasyf/cc-unichat", branch="other", checks={"Socket": "in_progress"})
    grade(story, H2, kind="no approval", verdict="pending", pr=other)
    quiet(story)

    landed = await changes.enqueuing("e.0", Effect("enqueue", {"change": FREE, "head": H1}), story.state)
    assert landed == ("change.landing", FREE, {"head": H1})
    merged, post_land = True, len(calls)
    landing_effects = story(*landed[:2], **landed[2])
    assert all(e.kind not in ("enqueue", "withdraw") and e.data.get("change") != other for e in landing_effects)

    story.at = deadline = story.state[FREE].wait.deadline
    deadline_effects = story("deadline.fired", FREE, deadline=deadline)
    reads = [e for e in deadline_effects if e.kind == "change.read"]
    assert reads == [Effect("change.read", {"change": FREE, "head": H1})]
    assert [e.data["events"] for e in deadline_effects if e.kind == "run.start"] == [[story.state.seq]]
    assert not ({"enqueue", "withdraw"} & set(story.kinds(deadline_effects)))
    quiet(story)

    out = await changes.reading("e.1", reads[0], story.state)
    closure_effects = story(*out[:2], **out[2])
    assert not story.state[FREE].open and story.state[FREE].status == "merged" and story.state[FREE].wait is None
    assert [e.data["events"] for e in closure_effects if e.kind == "run.start"] == [[story.state.seq]]
    assert not ({"enqueue", "withdraw", "publish"} & set(story.kinds(closure_effects)))
    assert story.state[other].open and story.state[other].verdict == "pending"

    quiet(story)
    before = story.state.subjects
    for guid in ("g-late-1", "g-late-1", "g-late-2"):
        assert story("github", "yasyf/cc-unichat", **pull(guid, H1, action="closed", state="merged", number=201)) == []
        assert story.state.subjects == before

    assert [c for c in calls if c[:2] == ("pr", "merge")] == [
        ("pr", "merge", story.state[FREE].url, "--admin", "--squash", "--match-head-commit", H1)
    ]
    post_reads = [c[-1] for c in calls[post_land:] if c[:2] == ("api", "graphql") and "mergeStateStatus" not in c[-1]]
    assert len(calls[post_land:]) == len(post_reads) == 1 and f'node(id: "{story.state[FREE].node}")' in post_reads[0]


@pytest.mark.anyio
@pytest.mark.parametrize(("mode", "trigger"), [("hourly", "deadline.fired"), ("catchup", "github.missed")])
async def test_a_held_pending_change_refreshes_checks_without_releasing_its_hold_or_enqueuing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, trigger: str
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    clock, reason, seen = [1_700_010_000.0], "wait for prerequisite PR", []
    rollup, live = [{"name": "test", "status": "IN_PROGRESS"}], ("change.read", "change.grade", "enqueue")

    async def fake_gh(*argv: str) -> str:
        return pulled(argv[-1], "o/r", rollup=rollup, files=("a.py",))

    async def run_effect(id: str, effect: Effect, state: State) -> Outcome | None:
        seen.append((effect.kind, dict(effect.data)))
        if (k := effect.kind) in live:
            return await EXECUTORS[k](id, effect, state)
        return ("post.published", effect.data["post"], {"ref": f"C1/{id}"}) if k == "publish" else None

    async def drain(d: Daemon) -> None:
        while tasks := [t for t in d.running if not t.done()]:
            await asyncio.gather(*tasks)

    async def ccu(d: Daemon, *args: str) -> dict[str, object]:
        res = await asyncio.to_thread(CliRunner().invoke, cli.main, list(args))
        assert res.exit_code == 0, res.output
        await drain(d)
        return json.loads(res.output)

    monkeypatch.setattr(changes, "gh", fake_gh)
    executors = dict.fromkeys((*live, "publish", "run.start", "title"), run_effect)
    keys = ("head", "checks", "verdict", "fresh", "approved", "ready", "holder", "why", "queued")
    db, sock = tmp_path / "log.db", tmp_path / "ccu.sock"
    d = Daemon(Log(db), executors, now=lambda: clock[0])
    d.submit("lane.asked", "lane-a", {"text": "fix it", "channel": "C1"})
    d.submit("task", f"ask-{d.state.seq}", {"brief": "open PR", "role": "operator"})
    await drain(d)
    held = (H1, False, holder := next(r.id for r in d.state.of(Run) if r.role == "operator"), reason, None)
    async with await d.listen(sock):
        monkeypatch.setenv("CCU_RUN", holder)
        await ccu(d, "change", PR, "--head", H1)
        d.submit("decision.answered", APPROVAL, {"answer": "Merge", "head": H1, "source": "slack"})
        await drain(d)
        await ccu(d, "change", PR, "--hold", reason)
        before = await ccu(d, "show", PR, "--json")
        assert [before[k] for k in keys] == [H1, {"test": "in_progress"}, "pending", True, *held]
        d.submit("run.ended", holder, {"outcome": "ok"})
        while rid := d.state["lane-a"].run:
            d.submit("inbox.read", rid, {"read": len(d.state[rid].inbox)})
            d.submit("run.ended", rid, {"outcome": "ok"})
        d.drift, clock[0] = d.drift + ((at := d.state[f"undo-{APPROVAL}"].wait.deadline) - clock[0]), at
        d.fire()
        await drain(d)
        seen[:], mark, rollup[0] = [], d.state.seq, {"name": "test", "conclusion": "SUCCESS"}
        if mode == "hourly":
            d.drift, clock[0] = d.drift + ((due := d.state[PR].wait.deadline) - clock[0]), due
            d.fire()
        else:
            async with await webhook.listen(d, webhook.secret(tmp_path), port=0):
                pass
        await drain(d)
        want = [H1, {"test": "success"}, "green", True, *held]
        assert [e.kind for e in d.log.events() if e.seq > mark] == [trigger, "change.read", "change.graded"]
        wake = {"run": f"run-{mark + 3}", "role": "owner", "about": "lane-a", "lane": "lane-a", "events": [mark + 3]}
        read, grade = ("change.read", {"change": PR, "head": H1}), ("change.grade", {"change": PR, "head": H1})
        assert seen == [read, grade, ("run.start", wake)]
        assert [(after := await ccu(d, "show", PR, "--json"))[k] for k in keys] == want
        assert not d.state.defects and (mode != "hourly" or after["wait"]["deadline"] == clock[0] + IDLE)
    d.timer and d.timer.cancel()
    d.log.db.close()
    d2 = Daemon(Log(db), executors, now=lambda: clock[0])
    seen.clear()
    async with await d2.listen(sock):
        assert [(await ccu(d2, "show", PR, "--json"))[k] for k in keys] == want and not (seen or d2.state.defects)
    d2.timer and d2.timer.cancel()
    d2.log.db.close()


def refuse_merge(monkeypatch: pytest.MonkeyPatch, status: str, error: str) -> list[tuple[str, ...]]:
    calls = landing(monkeypatch, "MERGEABLE", status, auto=False)
    base = changes.gh

    async def fake_gh(*argv: str) -> str:
        if argv[:2] == ("pr", "merge"):
            calls.append(argv)
            raise RuntimeError(f"gh pr merge {argv[2]}: GraphQL: {error}")
        return await base(*argv)

    monkeypatch.setattr(changes, "gh", fake_gh)
    return calls


@pytest.mark.anyio
async def test_landing_a_draft_never_marks_it_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    change, calls = approved().state[PR], refuse_merge(monkeypatch, "DRAFT", "Pull Request is still a draft")
    with suppress(RuntimeError):
        await Repo("o/r", {}).land(change, admin=True)
    assert not any(c[:2] == ("pr", "ready") or "mutation" in " ".join(c).lower() for c in calls)


@pytest.mark.anyio
async def test_authorized_landing_clears_draft_at_exact_head_only(monkeypatch: pytest.MonkeyPatch) -> None:
    story, calls, draft, oid = quiet(approved()), [], [True], [H1]
    url, effect = story.state[PR].url, Effect("enqueue", {"change": PR, "head": H1})

    async def fake_gh(*argv: str) -> str:
        calls.append(argv)
        if argv[:2] == ("api", "graphql"):
            repo = {"auto": True, "squash": True, "rebase": False, "merge": False}
            status = "DRAFT" if draft[0] else "CLEAN"
            node = {"isDraft": draft[0], "headRefOid": oid[0], "mergeable": "MERGEABLE", "mergeStateStatus": status}
            return json.dumps({"data": {"node": node | {"repository": repo}}})
        if argv == ("pr", "ready", url):
            draft[0] = False
            return ""
        if argv[:2] == ("pr", "merge") and (draft[0] or oid[0] != H1):
            raise RuntimeError(f"gh pr merge {url}: GraphQL: Pull Request is still a draft")
        return ""

    monkeypatch.setattr(changes, "gh", fake_gh)
    assert await changes.enqueuing("1.0", effect, story.state) == ("change.landing", PR, {"head": H1})
    assert [c[:2] for c in calls] == [("api", "graphql"), ("pr", "ready"), ("api", "graphql"), ("pr", "merge")]
    assert calls[-1] == ("pr", "merge", url, "--squash", "--match-head-commit", H1)

    calls.clear()
    draft[0], oid[0] = True, H2
    refused = await changes.enqueuing("2.0", effect, story.state)
    assert refused[:2] == ("change.landing", PR) and "still a draft" in refused[2]["error"]
    assert not any(c[:2] == ("pr", "ready") for c in calls)


@pytest.mark.parametrize(
    ("free", "error"),
    [(False, "Base branch was modified"), (True, "Pull Request is still a draft")],
    ids=["approved", "no-approval"],
)
def test_a_refused_landing_waits_for_a_fresh_ready_without_reenqueueing(free: bool, error: str) -> None:
    if free:
        story, pr, kind = free_story(), FREE, "no approval"
        story("change.reported", pr, run="run-4", head=H1)
        read(story, H1, pr, checks={"ci": "success"})
        grade(story, H1, kind=kind, verdict="green", pr=pr)
        story("change.reported", pr, run="run-4", head=H1, ready=True)
        quiet(story)
    else:
        story, pr, kind = quiet(approved()), PR, None
    assert story.kinds(story("change.landing", pr, head=H1, error=error)) == ["run.start"]
    change = story.state[pr]
    assert change.ready is True and (change.marked if free else change.approved) == H1
    assert enqueues(read(story, H1, pr, checks={"ci": "success"})) == []
    assert enqueues(grade(story, H1, kind=kind, verdict="green", pr=pr)) == []
    assert (deadline := story.state[pr].wait.deadline) is not None
    story.at = deadline
    assert enqueues(story("deadline.fired", pr, deadline=deadline)) == []
    ready = {"run": "run-4", "head": H1} if free else {}
    assert enqueues(story("change.reported", pr, ready=True, **ready)) == [{"change": pr, "head": H1}]


class RefusedLandingQueued(AssertionError):
    why = "a refused direct merge leaves the change queued at its head with no reason on it"


@pytest.mark.anyio
@pytest.mark.xfail(strict=True, raises=RefusedLandingQueued, reason=RefusedLandingQueued.why)
async def test_a_refused_landing_is_not_left_queued_and_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    error, story = "Base branch was modified", quiet(approved())
    refuse_merge(monkeypatch, "CLEAN", error)
    before = (run.open_row(story.state, story.state[PR], None, {}), run.subject_row(story.state[PR]))
    outcome = await changes.enqueuing("1.0", Effect("enqueue", {"change": PR, "head": H1}), story.state)
    assert outcome[:2] == ("change.landing", PR) and error in str(outcome[2])
    story(*outcome[:2], **outcome[2])
    change = story.state[PR]
    assert (change.ready, change.approved) == (True, H1)
    after = (run.open_row(story.state, change, None, {}), run.subject_row(change))
    exposed = [{k: v for k, v in a.items() if b.get(k) != v} for b, a in zip(before, after, strict=True)]
    text = json.dumps(exposed, default=str)
    queued = (change.queued, after[0].get("queued"), after[1].get("queued"))
    if any(q is not None for q in queued) or H1 not in text or error not in text:
        raise RefusedLandingQueued(f"queued={change.queued!r} exposed={exposed!r}")


def scoped_check(
    name: str,
    wf: str,
    conclusion: str | None,
    run_id: int,
    job_id: int,
    updated: str,
    *,
    started: str | None = None,
    completed: str | None = None,
) -> dict:
    node = {
        "name": name,
        "conclusion": conclusion,
        "status": "COMPLETED" if conclusion else "IN_PROGRESS",
        "detailsUrl": f"{ACTIONS}/{run_id}/job/{job_id}",
        "checkSuite": {"updatedAt": updated, "branch": {"name": "fix"}, "workflowRun": {"workflow": {"name": wf}}},
    }
    if started:
        node["startedAt"] = started
    if completed:
        node["completedAt"] = completed
    return node


def check_hook(
    name: str,
    status: str,
    conclusion: str | None,
    *,
    run_id: int | None = None,
    branch: str = "fix",
    started_at: str | None = None,
    completed_at: str | None = None,
) -> dict:
    cr: dict[str, object] = {
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "head_sha": H1,
        "check_suite": {"head_branch": branch},
        "pull_requests": [{"number": 201}],
    }
    if run_id is not None:
        cr["details_url"] = f"{ACTIONS}/{run_id}/job/{run_id}1"
    if started_at:
        cr["started_at"] = started_at
    if completed_at:
        cr["completed_at"] = completed_at
    found = webhook.facts("check_run", {"check_run": cr})
    assert found is not None
    return {"event": "check_run", **found}


async def regrade(story: Story) -> list[Effect]:
    out = await changes.grading("g", Effect("change.grade", {"change": FREE, "head": H1}), story.state)
    return story(*out[:2], **out[2])


@pytest.mark.anyio
async def test_same_name_jobs_across_workflows_never_hide_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    t1, t2 = "2026-12-30T03:23:00Z", "2026-12-30T03:24:00Z"
    # GraphQL: macOS skipped updated AFTER CI failed still grades red.
    rollup = [
        scoped_check("test", "macOS", "SKIPPED", 10, 1, t2, completed=t2),
        scoped_check("test", "CI", "FAILURE", 20, 2, t1, completed=t1),
    ]
    suites = [
        {"branch": {"name": "fix"}, "workflowRun": {"databaseId": 10, "workflow": {"name": "macOS"}}},
        {"branch": {"name": "fix"}, "workflowRun": {"databaseId": 20, "workflow": {"name": "CI"}}},
    ]
    rollup_gh(monkeypatch, rollup, {"20": [{"id": 2, "steps": [{"n": 1}]}]}, suites=suites)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    assert story.state[FREE].checks == {"macOS / test": "skipped", "CI / test": "failure"}
    assert story.state[FREE].verdict == "red"

    # Webhooks: both arrival orders (and unseeded fallback) grade red; foreign branch ignored.
    mac = check_hook("test", "completed", "skipped", run_id=10, completed_at=t2)
    ci_fail = check_hook("test", "completed", "failure", run_id=20, completed_at=t1)
    for seeded, order in ((suites, (mac, ci_fail)), (suites, (ci_fail, mac)), (None, (ci_fail, mac))):
        rollup_gh(monkeypatch, [], {}, suites=seeded)
        story = free_story()
        story("change.reported", FREE, run="run-4", head=H1)
        await read_and_grade(story)
        for i, ev in enumerate(order, 1):
            story("github", "yasyf/cc-unichat", guid=f"c{i}", **ev)
        await regrade(story)
        assert story.state[FREE].verdict == "red"
        scoped = {"macOS / test": "skipped", "CI / test": "failure"}
        assert story.state[FREE].checks == (scoped if seeded else {"#20 / test": "failure", "#10 / test": "skipped"})
    other = check_hook("test", "completed", "failure", run_id=99, branch="other", completed_at="2026-12-30T03:27:00Z")
    assert story("github", "yasyf/cc-unichat", guid="other", **other) == []


@pytest.mark.anyio
async def test_reversed_check_deliveries_same_id_rerun_and_stepless_unrun_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    t0, t1, t2, t3 = (
        "2026-12-30T03:45:58Z",
        "2026-12-30T03:46:00Z",
        "2026-12-30T03:47:00Z",
        "2026-12-30T03:48:00Z",
    )
    suites = [{"branch": {"name": "fix"}, "workflowRun": {"databaseId": 20, "workflow": {"name": "CI"}}}]
    rollup_gh(monkeypatch, [], {}, suites=suites)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)

    # Observed yasyf/cc-ui sequence: finished delivery arrives before in_progress (older and tied).
    sock_done = check_hook("Socket Security: Project Report", "completed", "success", completed_at=t1)
    ci_done = check_hook("test", "completed", "success", run_id=20, completed_at=t1)
    story("github", "yasyf/cc-unichat", guid="s1", **sock_done)
    story("github", "yasyf/cc-unichat", guid="c1", **ci_done)
    await regrade(story)
    assert story.state[FREE].verdict == "green"

    for i, ev in enumerate(
        (
            check_hook("Socket Security: Project Report", "in_progress", None, started_at=t0),
            check_hook("Socket Security: Project Report", "in_progress", None, started_at=t1),
            check_hook("test", "in_progress", None, run_id=20, started_at=t0),
        ),
        1,
    ):
        assert story("github", "yasyf/cc-unichat", guid=f"late{i}", **ev) == []
    assert story.state[FREE].checks == {"Socket Security: Project Report": "success", "CI / test": "success"}

    # Real same-id rerun with newer timestamps reopens and completes green.
    rerun_start = check_hook("test", "in_progress", None, run_id=20, started_at=t2)
    effects = story("github", "yasyf/cc-unichat", guid="r1", **rerun_start)
    assert Effect("change.grade", {"change": FREE, "head": H1}) in effects
    await regrade(story)
    assert story.state[FREE].checks["CI / test"] == "in_progress" and story.state[FREE].verdict == "pending"
    rerun_done = check_hook("test", "completed", "success", run_id=20, completed_at=t3)
    story("github", "yasyf/cc-unichat", guid="r2", **rerun_done)
    await regrade(story)
    assert story.state[FREE].checks["CI / test"] == "success" and story.state[FREE].verdict == "green"

    # Regression: admin-merge stepless failure webhook at T then authoritative read unrun at same T grades green.
    t4 = "2026-12-30T03:49:00Z"
    stepless = check_hook("test", "completed", "failure", run_id=20, completed_at=t4)
    assert story("github", "yasyf/cc-unichat", guid="u1", **stepless) == [
        Effect("change.read", {"change": FREE, "head": H1})
    ]
    assert story.state[FREE].checks["CI / test"] == "failure"
    unrun_rollup = [
        {"name": "Socket Security: Project Report", "conclusion": "SUCCESS", "status": "COMPLETED", "completedAt": t1},
        scoped_check("test", "CI", "FAILURE", 20, 201, t4, completed=t4),
    ]
    rollup_gh(monkeypatch, unrun_rollup, {"20": [{"id": 201, "steps": []}]}, suites=suites)
    await read_and_grade(story)
    assert story.state[FREE].checks == {"Socket Security: Project Report": "success", "CI / test": "unrun"}
    assert story.state[FREE].verdict == "green"


@pytest.mark.anyio
async def test_a_workflow_run_with_no_job_yet_holds_green(monkeypatch: pytest.MonkeyPatch) -> None:
    # cc-unichat#801: Socket passed while the CI run GitHub already listed had posted no job.
    t1, t2 = "2026-12-30T12:28:30Z", "2026-12-30T12:28:42Z"
    ci = {"branch": {"name": "fix"}, "workflowRun": {"databaseId": 20, "workflow": {"name": "CI"}}}
    socket = check_hook("Socket Security: Project Report", "completed", "success", completed_at=t1)
    rollup_gh(monkeypatch, [], {}, suites=[ci | {"status": "QUEUED"}])
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    story("github", "yasyf/cc-unichat", guid="s1", **socket)
    await regrade(story)
    assert story.state[FREE].checks == {"CI / #20": "queued", "Socket Security: Project Report": "success"}
    assert story.state[FREE].verdict == "pending"

    done = check_hook("test", "completed", "success", run_id=20, completed_at=t2)
    story("github", "yasyf/cc-unichat", guid="c1", **done)
    await regrade(story)
    assert story.state[FREE].checks == {"Socket Security: Project Report": "success", "CI / test": "success"}
    assert story.state[FREE].verdict == "green"

    # A run that finished without a job, or already posted one, adds no wait of its own.
    job = scoped_check("test", "CI", "SUCCESS", 20, 2, t2, completed=t2)
    for rollup, status in (([], "COMPLETED"), ([job], "IN_PROGRESS")):
        rollup_gh(monkeypatch, rollup, {}, suites=[ci | {"status": status}])
        story = free_story()
        story("change.reported", FREE, run="run-4", head=H1)
        await read_and_grade(story)
        assert "CI / #20" not in story.state[FREE].checks


@pytest.mark.anyio
async def test_filtered_repo_gate_ignores_unrequired_scoped_actions_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    class FilteredRepo(Repo):
        def gate(self, change: Change) -> str:
            req = {k: v for k, v in change.checks.items() if k in self.config["required"]}
            return super().gate(replace(change, checks=req))

    plug = FilteredRepo("yasyf/cc-unichat", {"required": ["buildkite/test"]})
    monkeypatch.setitem(changes.REPOS, "yasyf/cc-unichat", plug)
    rollup = [
        {"context": "buildkite/test", "state": "SUCCESS", "createdAt": "2026-12-30T03:25:00Z"},
        scoped_check("test", "CI", None, 20, 2, "2026-12-30T03:25:00Z", started="2026-12-30T03:25:00Z"),
        scoped_check("check", "PR Events", "FAILURE", 30, 3, "2026-12-30T03:25:00Z", completed="2026-12-30T03:25:00Z"),
    ]
    rollup_gh(monkeypatch, rollup, {"30": [{"id": 3, "steps": [{"n": 1}]}]})
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1)
    await read_and_grade(story)
    assert story.state[FREE].checks["buildkite/test"] == "success"
    assert story.state[FREE].checks["CI / test"] == "in_progress"
    assert story.state[FREE].checks["PR Events / check"] == "failure"
    assert story.state[FREE].verdict == "green"
