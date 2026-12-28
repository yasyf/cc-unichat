from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli
from cc_unichat.changes import Approval, Change, PastQueue, named
from cc_unichat.daemon import Daemon
from cc_unichat.hosts import PROFILES
from cc_unichat.log import Log
from cc_unichat.model import Effect, Run
from tests.test_changes import FREE, H1, H2, H3, PR, enqueues, free_story, grade, pull, pulled
from tests.test_changes import read as feed_read
from tests.test_reduce import Story

GONE = 'stdout: {"data":{"r":{"pr":null}},"errors":[{"type":"NOT_FOUND","message":"Could not resolve"}]}'


@pytest.fixture(autouse=True)
def free_repo_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(PROFILES, "repos", {f"{FREE.split('/')[0]}/*": {"approval": False, "admin_merge": True}})


def pulled_pr(
    query: str,
    home: str,
    *,
    node: str = "PR_7",
    head: str = H1,
    state: str = "OPEN",
    title: str = "t",
    rollup: list[dict] | None = None,
) -> str:
    raw = json.loads(pulled(query, home, rollup=rollup, node=node))
    pr = raw["data"]["pr"] if "node(id:" in query else raw["data"]["r"]["pr"]
    pr |= {"headRefOid": head, "state": state, "title": title}
    return json.dumps(raw)


async def read(story: Story, at: str, effect: Effect | None = None) -> tuple[str, str, dict]:
    eff = effect or Effect("change.read", {"change": FREE, "head": H1})
    out = await changes.reading(at, eff, story.state)
    story(*out[:2], **out[2])
    return out


async def drive(story: Story, effects: list[Effect]) -> list[Effect]:
    more: list[Effect] = []
    for i, effect in enumerate(effects):
        if effect.kind == "change.read":
            out = await changes.reading(f"r-{i}", effect, story.state)
            more += story(*out[:2], **out[2])
    return more


@pytest.mark.anyio
async def test_a_change_is_read_by_its_node_id_once_found_so_renaming_its_repo_keeps_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []

    async def fake_gh(*argv: str) -> str:
        asked.append(argv[-1])
        return pulled(argv[-1], "yasyf/cc-unichat-old" if "node(id:" in argv[-1] else "yasyf/cc-unichat", node="PR_x")

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    await read(story, "1.0")
    assert 'repository(owner: "yasyf", name: "cc-unichat")' in asked[0]
    assert story.state[FREE].node == "PR_x"

    await read(story, "2.0")
    assert 'node(id: "PR_x")' in asked[1]
    assert story.state[FREE].url == "https://github.com/yasyf/cc-unichat-old/pull/201"
    assert named(story.state, "yasyf/cc-unichat-old", {"numbers": [201]}) == [story.state[FREE]]
    assert named(story.state, "yasyf/cc-unichat", {"numbers": [201]}) == []


@pytest.mark.anyio
async def test_a_pull_request_github_no_longer_serves_closes_its_change_instead_of_failing_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        return 1, GONE

    monkeypatch.setattr(changes, "spawned", fake_spawned)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    assert await read(story, "1.0") == ("change.read", FREE, {"asked": H1, "head": H1, "gone": True})
    assert story.state[FREE].status == "closed" and not story.state[FREE].open


@pytest.mark.anyio
async def test_a_read_that_fails_for_any_other_reason_still_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        return 1, "gh: HTTP 502"

    monkeypatch.setattr(changes, "spawned", fake_spawned)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    with pytest.raises(RuntimeError, match="502"):
        await read(story, "1.0")


@pytest.mark.anyio
async def test_a_reused_number_after_repo_recreation_tracks_the_new_pr_without_inheriting_old_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[str] = []
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    current = {"node": "PR_old", "head": H1, "state": "OPEN", "title": "old PR", "home": "yasyf/cc-unichat"}

    async def fake_gh(*argv: str) -> str:
        asked.append(argv[-1])
        return pulled_pr(
            argv[-1],
            current["home"],
            node=current["node"],
            head=current["head"],
            state=current["state"],
            title=current["title"],
            rollup=[ok],
        )

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    await drive(story, [Effect("change.read", {"change": FREE, "head": H1})])
    assert enqueues(grade(story, H1, kind="no approval", verdict="green", pr=FREE)) == [{"change": FREE, "head": H1}]
    assert story.state[FREE].marked == H1 and story.state[FREE].node == "PR_old"

    merged = pull("g-old-merge", H1, action="closed", state="merged", number=201) | {"title": "old PR"}
    story("github", "yasyf/cc-unichat", **merged)
    assert not story.state[FREE].open and story.state[FREE].status == "merged"

    story("task", "ask-2", brief="second task")
    new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")
    current = {"node": "PR_new", "head": H2, "state": "OPEN", "title": "new PR", "home": "yasyf/cc-unichat"}

    asked.clear()
    probe = story("change.reported", FREE, run=new_run, head=H2)
    assert [e.kind for e in probe] == ["change.read"] and probe[0].data["report"]["head"] == H2
    assert [c.id for c in story.state.of(Change)] == [FREE] and not story.state[FREE].open

    effects = await drive(story, probe)
    assert 'repository(owner: "yasyf", name: "cc-unichat")' in asked[0]
    assert "node(id:" not in asked[0]

    new_changes = [c for c in story.state.of(Change) if c.id != FREE]
    assert len(new_changes) == 1
    new = new_changes[0]
    assert (new.repo, new.number, new.head, new.node, new.title, new.open) == (
        "yasyf/cc-unichat",
        201,
        H2,
        "PR_new",
        "new PR",
        True,
    )
    assert (new.approved, new.tap, new.approval, new.marked, new.queued) == (None, None, None, None, None)
    assert Effect("change.grade", {"change": new.id, "head": H2}) in effects
    assert enqueues(grade(story, H2, kind="no approval", verdict="green", pr=new.id)) == []

    old = story.state[FREE]
    assert (old.status, old.open, old.node, old.head, old.marked, old.title) == (
        "merged",
        False,
        "PR_old",
        H1,
        H1,
        "old PR",
    )

    assert story("change.reported", FREE, run=new_run, head=H2) == []
    assert story("change.reported", FREE, run="run-4", head=H1, ready=False, why="old hold") == []
    assert story.state[new.id].head == H2 and story.state[new.id].ready is True
    assert len(list(story.state.of(Change))) == 2

    assert story("change.landing", FREE, head=H1, error="stale") == []
    assert story.state[new.id].open and story.state[new.id].queued is None

    ready = story("change.reported", FREE, run=new_run, head=H2, ready=True)
    assert enqueues(ready) == [{"change": new.id, "head": H2}]
    assert named(story.state, "yasyf/cc-unichat", {"numbers": [201]}) == [story.state[new.id]]


@pytest.mark.anyio
@pytest.mark.parametrize("old_status", ["merged", "closed"], ids=["legacy-merged", "legacy-closed"])
async def test_legacy_no_node_closed_change_tracks_reused_number_and_ignores_late_reports_for_original(
    monkeypatch: pytest.MonkeyPatch, old_status: str
) -> None:
    current = {"node": "PR_old", "head": H1, "state": old_status.upper(), "title": "old PR"}

    async def fake_gh(*argv: str) -> str:
        return pulled_pr(
            argv[-1],
            "o/r",
            node=current["node"],
            head=current["head"],
            state=current["state"],
            title=current["title"],
        )

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", PR, run="run-4", head=H1)
    feed_read(story, H1, PR, title="old PR", checks={"ci": "success"})
    grade(story, H1, verdict="green", pr=PR)
    old_card = story.state[PR].approval
    assert old_card is not None and story.state[old_card].open
    story("decision.answered", old_card, answer="Merge", head=H1, source="slack")
    assert story.state[PR].approved == H1
    story("github", "o/r", **pull("g-close", H1, action="closed", state=old_status, number=7))
    # Simulate legacy saved row with no node/home and stale readiness/hold fields.
    story.state = story.state.put(replace(story.state[PR], node="", home="", ready=False, why="old hold"))
    assert not story.state[PR].open and story.state[PR].node == ""

    # Late report for the original PR (same head OR changed head!) must NOT reopen or spawn a new Change.
    for late_head in (H1, H2):
        probe = story("change.reported", PR, run="run-4", head=late_head)
        assert await drive(story, probe) == []
        assert [c.id for c in story.state.of(Change)] == [PR] and not story.state[PR].open

    # Non-task / headless late update on closed change is an immediate no-op without probing.
    assert story("change.reported", PR, run=story.state["lane-a"].run, ready=True) == []

    # Now repo is recreated and a genuinely new open PR reuses #7.
    story("task", "ask-2", brief="new work")
    new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")
    current = {"node": "PR_new", "head": H2, "state": "OPEN", "title": "new PR"}

    probe = story("change.reported", PR, run=new_run, head=H2)
    await drive(story, probe)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.open, new.node, new.head, new.ready, new.why, new.approved, new.approval, new.tap) == (
        True,
        "PR_new",
        H2,
        True,
        "",
        None,
        None,
        None,
    )
    # Grading the new PR opens its own fresh Approval card; old PR & old Approval card remain untouched.
    grade_effects = grade(story, H2, verdict="green", pr=new.id)
    new_card = story.state[new.id].approval
    assert new_card is not None and new_card != old_card and story.state[new_card].open
    assert story.state[new_card].change == new.id and story.state[old_card].change == PR
    assert not any(e.kind == "publish" and e.data["post"].startswith(f"post-{old_card}") for e in grade_effects)
    assert story.state[PR].approved == H1 and story.state[PR].ready is False and story.state[PR].why == "old hold"


@pytest.mark.anyio
async def test_repeated_late_reports_for_original_node_ignore_changed_head_and_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mode = {"gone": False, "node": "PR_old", "head": H3, "state": "OPEN"}

    async def fake_spawned(*argv: str, stdin: str | None = None) -> tuple[int, str]:
        if mode["gone"]:
            return 1, GONE
        return 0, pulled_pr(argv[-1], "yasyf/cc-unichat", node=mode["node"], head=mode["head"], state=mode["state"])

    monkeypatch.setattr(changes, "spawned", fake_spawned)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    await drive(story, [Effect("change.read", {"change": FREE, "head": H1})])
    assert story.state[FREE].node == "PR_old"
    story("github", "yasyf/cc-unichat", **pull("g-closed", H1, action="closed", state="closed", number=201))
    assert not story.state[FREE].open

    # Even with a changed head (and even if GitHub says OPEN), the same authoritative node never spawns or reopens.
    story("task", "ask-2", brief="other task")
    other_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")
    probe = story("change.reported", FREE, run=other_run, head=H3, ready=True)
    assert await drive(story, probe) == []
    assert [c.id for c in story.state.of(Change)] == [FREE] and not story.state[FREE].open
    assert story.state[FREE].head == H1

    # NOT_FOUND during a closed-change probe is harmless and records no defect.
    mode["gone"] = True
    probe = story("change.reported", FREE, run=other_run, head=H2, ready=True)
    assert await drive(story, probe) == []
    assert [c.id for c in story.state.of(Change)] == [FREE] and story.state.defects == {}

    # A genuinely different PR node still rejects the old run, and lets a new run register it;
    # once it closes, late reports for IT are ignored too.
    mode |= {"gone": False, "node": "PR_new", "head": H2, "state": "OPEN"}
    assert story("change.reported", FREE, run="run-4", head=H2, ready=True) == []
    assert [c.id for c in story.state.of(Change)] == [FREE]

    probe = story("change.reported", FREE, run=other_run, head=H2, ready=True)
    await drive(story, probe)
    new = next(c for c in story.state.of(Change) if c.id != FREE)
    story("github", "yasyf/cc-unichat", **pull("g-new-merge", H2, action="closed", state="merged", number=201))
    assert not story.state[new.id].open
    mode |= {"head": H3, "state": "MERGED"}
    assert story("change.reported", FREE, run=other_run, head=H3, ready=True) == []
    story("task", "ask-2", brief="third task")
    third_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id not in ("run-4", other_run))
    probe = story("change.reported", FREE, run=third_run, head=H3, ready=True)
    assert await drive(story, probe) == []
    assert {c.id for c in story.state.of(Change)} == {FREE, new.id}


@pytest.mark.anyio
async def test_concurrent_duplicate_reports_for_reused_number_create_one_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_gh(*argv: str) -> str:
        return pulled_pr(argv[-1], "o/r", node="PR_new", head=H2, state="OPEN", title="new PR")

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", PR, run="run-4", head=H1)
    feed_read(story, H1, PR, node="PR_old", home="o/r")
    story("github", "o/r", **pull("g-merge", H1, action="closed", state="merged", number=7))

    story("task", "ask-2", brief="replacement")
    new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")
    p1 = story("change.reported", PR, run=new_run, head=H2)
    p2 = story("change.reported", PR, run=new_run, head=H2, lead={"headline": "Fix identity"})
    await drive(story, p1)
    await drive(story, p2)

    created = [c for c in story.state.of(Change) if c.id != PR]
    assert len(created) == 1
    assert created[0].node == "PR_new" and created[0].lead == {"headline": "Fix identity"}


@pytest.mark.anyio
async def test_stale_report_from_old_run_with_past_queue_never_creates_or_mutates_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ok = {"name": "Socket", "conclusion": "SUCCESS", "status": "COMPLETED", "detailsUrl": "https://socket.dev"}
    current = {"node": "PR_old", "head": H1, "state": "OPEN", "title": "old PR"}

    async def fake_gh(*argv: str) -> str:
        return pulled_pr(
            argv[-1],
            "yasyf/cc-unichat",
            node=current["node"],
            head=current["head"],
            state=current["state"],
            title=current["title"],
            rollup=[ok],
        )

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", FREE, run="run-4", head=H1, ready=True)
    await drive(story, [Effect("change.read", {"change": FREE, "head": H1})])
    story("github", "yasyf/cc-unichat", **pull("g-old-merge", H1, action="closed", state="merged", number=201))
    assert not story.state[FREE].open

    # New #201 appears on GitHub at H2 before any new run reports it.
    current = {"node": "PR_new", "head": H2, "state": "OPEN", "title": "new PR"}

    # Late report from old run-4 for H1 requesting past-queue must produce no record, card, or merge action.
    stale = story("change.reported", FREE, run="run-4", head=H1, ready=True, past_queue="urgent")
    assert stale == []
    assert [c.id for c in story.state.of(Change)] == [FREE]
    assert list(story.state.of(PastQueue)) == [] and list(story.state.of(Approval)) == []

    # Even if a different run sends a stale H1 report with past-queue while GitHub shows H2, it binds to H1 (no-op).
    story("owner.said", "C1/2.0", text="follow up", channel="C1")
    new_ask = f"ask-{story.state.seq}"
    story("judge.answered", new_ask, question="route", lane="lane-a", channel="C1")
    story("task", new_ask, brief="new replacement")
    new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")

    mismatched = story("change.reported", FREE, run=new_run, head=H1, ready=True, past_queue="urgent")
    assert await drive(story, mismatched) == []
    assert [c.id for c in story.state.of(Change)] == [FREE]
    assert list(story.state.of(PastQueue)) == [] and list(story.state.of(Approval)) == []

    # A legitimate new run reporting H2 registers the replacement credited to the new ask and run.
    probe = story("change.reported", FREE, run=new_run, head=H2, ready=True)
    effects = await drive(story, probe)
    new = next(c for c in story.state.of(Change) if c.id != FREE)
    assert (new.ask, new.run, new.head, new.node, new.title, new.open) == (
        new_ask,
        new_run,
        H2,
        "PR_new",
        "new PR",
        True,
    )
    assert Effect("change.grade", {"change": new.id, "head": H2}) in effects
    assert list(story.state.of(PastQueue)) == [] and enqueues(effects) == []

    # Late reports from old run-4 (unsuffixed or suffixed, any head) and stale H1 reports cannot mutate the replacement.
    lane = story.state["lane-a"].run
    for target in (FREE, new.id):
        for head in (H1, H2):
            stale_mut = story(
                "change.reported", target, run="run-4", head=head, ready=False, why="old", past_queue="no"
            )
            assert stale_mut == []
    assert story("change.reported", FREE, run=lane, head=H1, ready=False, why="stale", past_queue="no") == []
    assert (story.state[new.id].head, story.state[new.id].ready, story.state[new.id].why) == (H2, True, "")
    assert list(story.state.of(PastQueue)) == []


@pytest.mark.anyio
async def test_concurrent_reads_preserve_not_ready_hold_for_new_head_and_never_apply_to_another_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def setup(gh_head: dict[str, str]) -> tuple[Story, str]:
        async def fake_gh(*argv: str) -> str:
            return pulled_pr(argv[-1], "o/r", node="PR_new", head=gh_head["head"], state="OPEN", title="new PR")

        monkeypatch.setattr(changes, "gh", fake_gh)
        story = free_story()
        story("change.reported", PR, run="run-4", head=H1)
        feed_read(story, H1, PR, node="PR_old", home="o/r")
        story("github", "o/r", **pull("g-merge", H1, action="closed", state="merged", number=7))
        story("task", "ask-2", brief="replacement")
        new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")
        return story, new_run

    # 1. Same head H2: later hold finishes first, earlier ready finishes second -> hold must not vanish.
    story, new_run = setup({"head": H2})
    p1 = story("change.reported", PR, run=new_run, head=H2, ready=True)
    p2 = story("change.reported", PR, run=new_run, head=H2, ready=False, why="hold H2")
    await drive(story, p2)
    await drive(story, p1)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.head, new.ready, new.why) == (H2, False, "hold H2")

    # 2. Same head H2: hold sent first, metadata-only update sent second and finishes first -> hold must not vanish.
    story, new_run = setup({"head": H2})
    p1 = story("change.reported", PR, run=new_run, head=H2, ready=False, why="hold H2")
    p2 = story("change.reported", PR, run=new_run, head=H2, lead={"headline": "Fix"})
    await drive(story, p2)
    await drive(story, p1)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.head, new.ready, new.why, new.lead) == (H2, False, "hold H2", {"headline": "Fix"})

    # 3. Head advances H2 -> H3 concurrently: H3 hold finishes after H2 read -> advances to H3 and keeps hold.
    gh_head = {"head": H2}
    story, new_run = setup(gh_head)
    p1 = story("change.reported", PR, run=new_run, head=H2, ready=True)
    p2 = story("change.reported", PR, run=new_run, head=H3, ready=False, why="hold H3")
    await drive(story, p1)
    gh_head["head"] = H3
    await drive(story, p2)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.head, new.ready, new.why) == (H3, False, "hold H3")

    # 4. Head advances H2 -> H3 concurrently, H3 hold finishes first, older H2 read finishes second -> stays held at H3.
    gh_head = {"head": H3}
    story, new_run = setup(gh_head)
    p1 = story("change.reported", PR, run=new_run, head=H2, ready=True)
    p2 = story("change.reported", PR, run=new_run, head=H3, ready=False, why="hold H3")
    await drive(story, p2)
    gh_head["head"] = H2
    await drive(story, p1)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.head, new.ready, new.why) == (H3, False, "hold H3")

    # 5. Hold reported for H2 whose read sees H3 on GitHub must never apply H2's hold to H3 (before or after creation).
    gh_head = {"head": H3}
    story, new_run = setup(gh_head)
    hold_h2 = story("change.reported", PR, run=new_run, head=H2, ready=False, why="hold H2")
    ready_h3 = story("change.reported", PR, run=new_run, head=H3, ready=True)
    assert await drive(story, hold_h2) == []
    assert [c.id for c in story.state.of(Change)] == [PR]
    await drive(story, ready_h3)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    assert (new.head, new.ready, new.why) == (H3, True, "")
    assert await drive(story, hold_h2) == []
    assert (story.state[new.id].head, story.state[new.id].ready, story.state[new.id].why) == (H3, True, "")


@pytest.mark.anyio
async def test_cli_and_daemon_accept_reused_number_and_keep_old_record_addressable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    state = {"node": "PR_old", "head": H1, "state": "OPEN", "title": "old PR"}

    async def fake_gh(*argv: str) -> str:
        return pulled_pr(
            argv[-1], "o/r", node=state["node"], head=state["head"], state=state["state"], title=state["title"]
        )

    async def noop(id: str, effect: Effect, s: object) -> None:
        return None

    async def judge(id: str, effect: Effect, s: object) -> tuple[str, str, dict]:
        return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}

    monkeypatch.setattr(changes, "gh", fake_gh)
    executors = {
        "react": noop,
        "judge": judge,
        "run.start": noop,
        "change.read": changes.reading,
        "change.grade": noop,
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
    op_run = next(r.id for r in daemon.state.of(Run) if r.role == "operator")

    async with await daemon.listen(tmp_path / "ccu.sock"):
        monkeypatch.setenv("CCU_RUN", op_run)
        res = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", PR, "--head", H1])
        assert res.exit_code == 0, res.output
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

        merged = pull("g-merge", H1, action="closed", state="merged", number=7) | {"title": "old PR"}
        daemon.submit("github", "o/r", merged)
        assert not daemon.state[PR].open

        daemon.submit("task", "ask-1", {"brief": "open new PR", "role": "operator"})
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        op_run_2 = next(r.id for r in daemon.state.of(Run) if r.role == "operator" and r.id != op_run)

        state |= {"node": "PR_new", "head": H2, "state": "OPEN", "title": "new PR"}
        monkeypatch.setenv("CCU_RUN", op_run_2)
        res = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["change", "https://github.com/o/r/pull/7", "--head", H2]
        )
        assert res.exit_code == 0, res.output
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

        new = next(c for c in daemon.state.of(Change) if c.id != PR)
        assert new.open and new.title == "new PR" and new.node == "PR_new"

        monkeypatch.setenv("CCU_RUN", owner_run)
        held = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", new.id, "--hold", "reviewing"])
        assert held.exit_code == 0, held.output
        assert daemon.state[new.id].ready is False and daemon.state[new.id].why == "reviewing"
        assert daemon.state[PR].ready is True and daemon.state[PR].title == "old PR"

        missing_head = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", PR, "--ready"])
        assert missing_head.exit_code == 1 and f"--head {H2}" in missing_head.output
        assert daemon.state[new.id].ready is False and daemon.state[new.id].why == "reviewing"

        ready = await asyncio.to_thread(CliRunner().invoke, cli.main, ["change", PR, "--head", H2, "--ready"])
        assert ready.exit_code == 0, ready.output
        assert daemon.state[new.id].ready is True

        seq_ready = daemon.state.seq
        stale_closed_run = daemon.answer(
            {"kind": "change.reported", "subject": PR, "data": {"run": op_run, "head": H2, "ready": True}}
        )
        stale_closed_head = daemon.answer(
            {"kind": "change.reported", "subject": PR, "data": {"run": owner_run, "head": H1, "ready": True}}
        )
        assert "refused" in stale_closed_run and "refused" in stale_closed_head and daemon.state.seq == seq_ready

        # Unauthorized hold takeover via bare reused PR number is refused at request time too.
        assert "seq" in daemon.answer(
            {"kind": "change.reported", "subject": new.id, "data": {"run": op_run_2, "ready": False, "why": "op2 hold"}}
        )
        takeover_via_bare = daemon.answer(
            {"kind": "change.reported", "subject": PR, "data": {"run": owner_run, "ready": False, "why": "hijack"}}
        )
        assert "refused" in takeover_via_bare and op_run_2 in takeover_via_bare["refused"]
        assert "seq" in daemon.answer(
            {"kind": "change.reported", "subject": new.id, "data": {"run": op_run_2, "head": H2, "ready": True}}
        )

        shown_old = daemon.answer({"kind": "show", "subject": PR, "data": {}})
        shown_new = daemon.answer({"kind": "show", "subject": new.id, "data": {}})
        assert shown_old["title"] == "old PR" and shown_old["status"] == "merged"
        assert shown_new["title"] == "new PR" and shown_new["status"] == "open"
    if daemon.timer:
        daemon.timer.cancel()


@pytest.mark.anyio
async def test_delayed_reopened_ready_probe_cannot_move_or_release_held_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gh_head = {"head": H2}

    async def fake_gh(*argv: str) -> str:
        return pulled_pr(argv[-1], "o/r", node="PR_new", head=gh_head["head"], state="OPEN", title="new PR")

    monkeypatch.setattr(changes, "gh", fake_gh)
    story = free_story()
    story("change.reported", PR, run="run-4", head=H1)
    feed_read(story, H1, PR, node="PR_old", home="o/r")
    story("github", "o/r", **pull("g-merge", H1, action="closed", state="merged", number=7))
    story("task", "ask-2", brief="replacement")
    new_run = next(r.id for r in story.state.live(Run) if r.role == "builder" and r.id != "run-4")

    probe = story("change.reported", PR, run=new_run, head=H2)
    await drive(story, probe)
    new = next(c for c in story.state.of(Change) if c.id != PR)
    story("change.reported", new.id, run=new_run, ready=False, why="hold replacement")
    before = story.state[new.id]

    # A stale H1 ready probe arriving via change.read (even with a newer seq) must not move or unhold live replacement.
    stale_report = {"run": new_run, "head": H1, "ready": True, "seq": story.state.seq + 1}
    raw_read = {
        "asked": H1,
        "head": H1,
        "title": "new PR",
        "body": "",
        "state": "open",
        "base": "main",
        "branch": "fix",
        "files": ["a.py"],
        "comments": [],
        "checks": {},
        "node": "PR_new",
        "home": "o/r",
        "report": stale_report,
    }
    assert story("change.read", PR, **raw_read) == []
    assert story.state[new.id] == before and story.state.defects == {}
