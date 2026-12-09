from __future__ import annotations

import pytest

from cc_unichat import changes
from cc_unichat.changes import named
from cc_unichat.model import Effect
from tests.test_changes import FREE, H1, free_story, pulled
from tests.test_reduce import Story

GONE = 'stdout: {"data":{"r":{"pr":null}},"errors":[{"type":"NOT_FOUND","message":"Could not resolve"}]}'


async def read(story: Story, at: str) -> tuple[str, str, dict]:
    out = await changes.reading(at, Effect("change.read", {"change": FREE, "head": H1}), story.state)
    story(*out[:2], **out[2])
    return out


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
