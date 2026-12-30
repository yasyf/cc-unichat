from __future__ import annotations

import asyncio
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, config, picture, run
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.judge import Pick, Yes
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Effect, Run, State
from cc_unichat.sim import Scenario, after, live, play, scripted
from cc_unichat.sim.grade import grade

pytestmark = pytest.mark.anyio
SCENARIOS = sorted((Path(__file__).parent.parent / "scenarios").glob("*.toml"))


@pytest.mark.parametrize("path", SCENARIOS, ids=lambda path: path.stem)
async def test_a_scenario_meets_what_it_expects(path: Path, tmp_path: Path) -> None:
    scenario = Scenario.load(path)
    assert grade(scenario, await play(scenario, tmp_path)) == []


async def test_a_twice_silent_turn_tallies_owner_unanswered_and_waits_on_the_owner(tmp_path: Path) -> None:
    trace = await play(Scenario.load(Path(__file__).parent.parent / "scenarios/silent-owner.toml"), tmp_path)
    assert trace.state["ask-1"].wait == OWNER and trace.state.defects == {"owner.unanswered": 1}
    assert [event.kind for event in trace.events].count("run.ended") == 2


async def test_a_missed_expectation_is_named(tmp_path: Path) -> None:
    scenario = Scenario(
        name="strict",
        events=[{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "hi"}}],
        judge=[{"lane": "lane-a"}],
        turns=[{"role": "owner", "dollars": 3.0}, {"role": "owner"}],
        expect={"dollars": 1, "model_calls": 1, "closed": ["ask-1"], "answer_s": -1},
    )
    assert grade(scenario, await play(scenario, tmp_path)) == [
        "no defects",
        "answer_s",
        "dollars",
        "model_calls",
        "closed",
    ]


async def test_an_undone_decision_stops_the_task_and_run_it_started(tmp_path: Path) -> None:
    scenario = Scenario.load(Path(__file__).parent.parent / "scenarios/slack-transport.toml")
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == []
    task, stopped = trace.state["task-18"], trace.state["run-18"]
    assert (task.open, task.outcome, task.why) == (False, "stopped", "owner undid dec-6")
    assert (stopped.open, stopped.outcome, stopped.result) == (
        False,
        "stopped",
        "stopped: owner undid dec-6",
    )


async def test_curate_scenario_records_fresh_brief_and_runs_a_second_owner_turn(tmp_path: Path) -> None:
    scenario = Scenario.load(Path(__file__).parent.parent / "scenarios/curate.toml")
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == []
    lane = trace.state["lane-curate"]
    assert lane.brief == "Phase one complete; ready for phase two." and lane.curated > 0.0
    assert len([r for r in trace.state.of(Run) if r.role == "owner" and r.about == "lane-curate"]) == 2


@pytest.mark.parametrize(
    ("name", "written", "moved"),
    [("dashboard", "dec-36", "dec-35"), ("slack-transport", "dec-6", "dec-5")],
    ids=["dashboard-decision", "slack-transport-decision"],
)
async def test_a_late_title_plays_the_scenario_as_written_with_its_ids_mapped_onto_the_live_trace(
    name: str, written: str, moved: str, tmp_path: Path
) -> None:
    scenario = Scenario.load(Path(__file__).parent.parent / f"scenarios/{name}.toml")
    on_time = scripted(scenario, Daemon(Log(tmp_path / "title.db"), {}), {}, {})["title"]

    async def late(id: str, effect: Effect, state: State) -> Outcome | None:
        await after(0.5)
        return await on_time(id, effect, state)

    trace = await play(scenario, tmp_path, {"title": late})
    assert grade(scenario, trace) == []
    assert written not in trace.state.subjects and moved in trace.state.subjects


async def dial(sock: Path, request: dict[str, Any]) -> dict[str, Any]:
    reader, writer = await asyncio.open_unix_connection(sock)
    writer.write(json.dumps(request).encode() + b"\n")
    await writer.drain()
    reply = json.loads(await reader.readline())
    writer.close()
    await writer.wait_closed()
    return reply


async def test_a_real_turn_says_through_the_daemon_socket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def start(id: str, effect: Effect, state: State) -> Outcome:
        doc = {"blocks": [{"kind": "text", "text": "Nothing is in flight."}]}
        bad = {"kind": "say", "subject": "ask-1", "data": {"run": effect.data["run"], "doc": doc, "to": "nowhere"}}
        assert "refused" in await dial(tmp_path / "ccu.sock", bad)
        said = {"kind": "say", "subject": "ask-1", "data": {"run": effect.data["run"], "doc": doc, "done": True}}
        assert "seq" in await dial(tmp_path / "ccu.sock", said)
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    monkeypatch.setitem(EXECUTORS, "run.start", start)
    events = [{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "status?"}}]
    real = Scenario(
        "real", events, [{"lane": "lane-main"}], [{"role": "owner", "real": True}], expect={"closed": ["ask-1"]}
    )
    trace = await play(real, tmp_path)
    assert grade(real, trace) == []
    assert not trace.state["ask-1"].open and [e.kind for e in trace.events].count("say") == 1


async def test_a_live_table_with_no_runner_fails_by_name() -> None:
    assert (await live.run('[[bogus]]\nname = "x"\n', 1))[0] == ["no runner for [[bogus]]"]


async def test_fronted_loads_only_the_configured_sim_repo_patches_pictures_and_checks_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def git(*argv: str) -> None:
        subprocess.run(["git", "-C", str(tmp_path), *argv], check=True, capture_output=True)

    (tmp_path / ".claude/unichat").mkdir(parents=True)
    (tmp_path / ".claude/unichat/config.toml").write_text('plugin = "Target"\nrules = "target repo rules"\n')
    plugin = "from cc_unichat.changes import Repo\n\nclass Target(Repo):\n    pass\n"
    (tmp_path / ".claude/unichat/plugin.py").write_text(plugin)
    git("init", "-q")
    git("add", ".")
    git("-c", "user.email=a@b", "-c", "user.name=a", "commit", "-qm", "plugin")
    git("update-ref", "refs/remotes/origin/HEAD", "HEAD")

    prod_home, prod_pictures, send_page = run.HOME, picture.PICTURES, False
    seen: dict[str, Any] = {}

    async def fake_judge(id: str, effect: Effect, state: State) -> Outcome:
        q = effect.data["question"]
        data = {"question": q, "lane": "lane-main"} if q == "route" else {"question": q, "note": None}
        return "judge.answered", effect.data["about"], data

    async def fake_title(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": "Status", "text": effect.data["text"]}

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        seen["home"] = run.HOME
        seen["xdg"] = Path(os.environ["XDG_STATE_HOME"]) / "cc-unichat"
        seen["pictures"] = picture.PICTURES
        seen["repos"] = {name: (type(r).__name__, r.rules()) for name, r in changes.REPOS.items()}
        if send_page:
            page = {"title": "Drive", "blocks": [{"kind": "text", "text": "Nothing is running."}]}
            req = {"kind": "page", "subject": "lane-main", "data": {"run": effect.data["run"], **page}}
            assert "seq" in await dial(run.HOME / "ccu.sock", req)
        doc = {"blocks": [{"kind": "text", "text": "Nothing is in flight."}]}
        said = {"kind": "say", "subject": "ask-1", "data": {"run": effect.data["run"], "doc": doc, "done": True}}
        assert "seq" in await dial(run.HOME / "ccu.sock", said)
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    (machine := tmp_path / "home/unichat/config.toml").parent.mkdir(parents=True)
    machine.write_text(f'[sim]\nrepo = "o/r"\nclone = "{tmp_path}"\n')
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(config, "target", lambda: ("o/target", tmp_path, "deadbeef"))
    fakes = {"judge": fake_judge, "title": fake_title, "run.start": fake_start}
    for kind, fn in fakes.items():
        monkeypatch.setitem(EXECUTORS, kind, fn)

    assert await live.fronted({"name": "status", "said": "status?", "answer_s": 30}) == []
    assert seen["home"] == seen["xdg"] and seen["home"] != prod_home
    assert seen["pictures"] == seen["home"] / "pictures" and seen["pictures"] != prod_pictures
    assert seen["repos"] == {"o/r": ("Target", "target repo rules")}
    assert "o/r" not in changes.REPOS and run.HOME == prod_home and picture.PICTURES == prod_pictures

    toml = '[[front]]\nname = "drive"\nsaid = "how is the drive going"\npage = true\nanswer_s = 30\n'
    assert await live.run(toml, 2) == (["drive: page", "drive: page"], "")
    send_page = True
    assert await live.run(toml, 1) == ([], "")

    machine.unlink()
    assert await live.fronted({"name": "status", "said": "status?", "answer_s": 30}) == []
    assert seen["repos"] == {}


async def test_a_missing_expected_id_fails_the_check_without_raising(tmp_path: Path) -> None:
    scenario = Scenario(
        name="missing",
        events=[{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "hi", "channel": "C1"}}],
        judge=[{"lane": "lane-a", "channel": "C1"}],
        turns=[
            {
                "role": "owner",
                "calls": [
                    {
                        "kind": "say",
                        "subject": "ask-1",
                        "data": {"doc": {"blocks": [{"kind": "text", "text": "done"}]}, "done": True},
                    }
                ],
            }
        ],
        expect={"closed": ["ask-99"], "open": ["ask-98"]},
    )
    assert grade(scenario, await play(scenario, tmp_path)) == ["closed", "open"]


async def test_a_scripted_turn_call_ccu_refuses_fails_the_trace_and_grade(tmp_path: Path) -> None:
    doc = {"blocks": [{"kind": "options", "options": [{"label": "Ship"}, {"label": "Wait"}]}]}
    scenario = Scenario(
        name="untitled-decide",
        events=[{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "ship it?", "channel": "C1"}}],
        judge=[{"lane": "lane-a", "channel": "C1"}],
        turns=[{"role": "owner", "calls": [{"kind": "decide", "subject": "ask-1", "data": {"doc": doc}}]}],
    )
    trace = await play(scenario, tmp_path)
    assert grade(scenario, trace) == ["no defects"]
    assert trace.state.defects == {"effect.failed:run.start": 1}
    assert not [e for e in trace.events if e.kind == "decide"]
    failed = [e for e in trace.events if e.kind == "effect.failed"]
    assert len(failed) == 1 and "needs a title" in failed[0].data["error"]


async def test_voice_posts_grade_by_whole_post_verdict_and_note_hits(monkeypatch: pytest.MonkeyPatch) -> None:
    voice = {
        "V1": {"text": "Be brief.", "applies": ["any"]},
        "V2": {"text": "Skip fluff.", "applies": ["status"]},
    }
    answers = {
        "good with hit": {"owner": "good", "V1": True},
        "bad without listed hit": {"owner": "bad", "V1": True, "V2": False},
        "bad called good": {"owner": "good", "V1": False},
        "unscored post": {"owner": "bad", "V1": True},
    }
    asked: list[tuple[dict[str, Any], dict[str, Any]]] = []

    async def fake_sonnet(
        context: dict[str, Any], questions: dict[str, Any], spent: list[dict[str, Any]], *, cwd: str | None = None
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if "voice" not in context:
            return {k: k == "status" and context["post"] == "bad without listed hit" for k in questions}, spent
        asked.append((context, questions))
        return answers[context["post"]], spent

    monkeypatch.setattr(live, "criteria", lambda step: voice if step == "6-voice" else {})
    monkeypatch.setattr(live, "sonnet", fake_sonnet)

    toml = """
[[posts]]
row = "K1"
text = "good with hit"
verdict = "good"

[[posts]]
row = "K2"
text = "bad without listed hit"
thread = ["earlier"]
audience = "his teammates, in a shared channel"
verdict = "bad"
criteria = ["V2"]

[[posts]]
row = "K3"
text = "bad called good"
verdict = "bad"
criteria = ["V1"]

[[posts]]
row = "K4"
text = "unscored post"
verdict = "good"
scored = false
praised = "speed"
"""
    failures, notes = await live.run(toml, 1)

    assert failures == ["K3: bad post read as good, breaking []"]
    assert notes == ", ".join(
        [
            "K1 breaking ['V1']",
            "K2 breaking ['V1'] (listed ['V2'])",
            "K3 breaking [] (listed ['V1'])",
            "K4 (not scored: speed) read as bad, breaking ['V1']",
            "good posts agree 1/1",
            "bad posts agree 1/2",
        ]
    )
    assert list(asked[0][0]) == ["voice", "criteria", "post"]
    assert list(asked[1][0]) == ["voice", "criteria", "post", "thread", "audience"]
    assert asked[1][0]["audience"] == "his teammates, in a shared channel"
    assert list(asked[0][1]) == ["owner", "V1"]
    assert asked[0][1]["owner"] == Pick("Would the owner call `post` good or bad?", live.WHOLE)
    assert asked[0][1]["V1"] == Yes("Does `post` clearly break `criteria.V1`?", *live.BREAKS)
    assert asked[1][1]["owner"] == Pick(
        "Would the owner call `post`, read below the earlier messages of its thread in `thread`, good or bad?",
        live.WHOLE,
    )
    assert live.fixture({"said": "hi"})["ask-0"].wait == OWNER


def test_a_live_case_lane_keeps_its_own_channel() -> None:
    state = live.fixture({"lanes": [{"id": "lane-main"}, {"id": "lane-meta", "channel": "web/lane-meta"}]})
    assert (state["lane-main"].channel, state["lane-meta"].channel) == ("C1", "web/lane-meta")


async def test_a_sim_run_that_crashes_ends_every_resident_it_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import pi

    spawned: list[subprocess.Popen[bytes]] = []

    async def crash(scenario: Scenario, home: Path, executors: Any = None) -> None:
        resident = subprocess.Popen(["sh", "-c", "sleep 60 & wait"], start_new_session=True)
        spawned.append(resident)
        pi.write_meta(home, "lane-main", {"pgid": resident.pid})
        raise RuntimeError("sim crashed")

    monkeypatch.setattr(live, "play", crash)
    with pytest.raises(RuntimeError, match="sim crashed"):
        await live.fronted({"name": "status", "said": "status?", "answer_s": 30})
    assert spawned[0].wait(timeout=5) is not None
    with pytest.raises(ProcessLookupError):
        os.killpg(spawned[0].pid, 0)


async def test_prefix_tokens_reads_bedrock_usage_with_no_iterations(monkeypatch: pytest.MonkeyPatch) -> None:
    import spawnllm
    from spawnllm.backends.claude import ClaudeCliBackend

    totals = iter(
        [
            {"input_tokens": 10, "cache_creation_input_tokens": 90, "cache_read_input_tokens": 0},
            {"input_tokens": 5, "cache_creation_input_tokens": 15, "cache_read_input_tokens": 0},
        ]
    )

    async def fake_run(spec: Any, backend: Any) -> Any:
        return type("R", (), {"output": type("O", (), {"raw": ""})()})()

    monkeypatch.setattr(spawnllm, "run", fake_run)
    monkeypatch.setattr(ClaudeCliBackend, "accounting", lambda self, raw: (None, next(totals) | {"iterations": []}))
    assert await live.prefix_tokens() == 80


async def test_cli_shown_serves_scoped_dashboard_routes_links_and_isolated_preview(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import contextlib
    import re
    from urllib.parse import quote

    import httpx

    from cc_unichat import cli, web
    from cc_unichat.daemon import Drives

    prod_home = tmp_path / "prod-home"
    prod_home.mkdir()
    monkeypatch.setattr(cli, "HOME", prod_home)

    web_hosts: list[Any] = []
    real_web = web.Web

    def spy_web(daemon: Any, *a: Any, **kw: Any) -> Any:
        web_hosts.append(daemon)
        return real_web(daemon, *a, **kw)

    monkeypatch.setattr(web, "Web", spy_web)

    async def start_shown(scenario: Scenario, home: Path) -> tuple[asyncio.Task[None], str]:
        ready: asyncio.Future[str] = asyncio.get_running_loop().create_future()

        def capture_echo(msg: Any = "", **kw: Any) -> None:
            text = str(msg)
            if text.startswith("dashboard: ") and not ready.done():
                ready.set_result(text.removeprefix("dashboard: ").split()[0])

        monkeypatch.setattr(cli.click, "echo", capture_echo)
        task = asyncio.create_task(cli.shown(scenario, home, 0))
        return task, await asyncio.wait_for(ready, 10.0)

    # 1. Multi-lane dashboard scenario serves scoped Drives/Web with all decisions, visuals, approvals, and pages.
    dash_home = tmp_path / "dash"
    dash_home.mkdir()
    dash_scenario = Scenario.load(Path(__file__).parent.parent / "scenarios/dashboard.toml")
    t1, base1 = await start_shown(dash_scenario, dash_home)
    try:
        assert len(web_hosts) == 1 and isinstance(web_hosts[0], Drives)
        async with httpx.AsyncClient(base_url=base1) as client:
            root_html = await client.get("/")
            assert root_html.status_code == 200 and "one-drive dashboard" in root_html.text
            drives_res = await client.get("/api/drives")
            assert drives_res.status_code == 200
            by_id = {d["id"]: d for d in drives_res.json()["drives"]}
            assert {"ask-1", "ask-21", "ask-32"} <= set(by_id)
            assert any(k.endswith(".defect-41.0") for k in by_id)

            inc = (await client.get("/api/drives/ask-21")).json()
            assert len(inc["decisions"]) == 1
            inc_dec_id = inc["decisions"][0]["id"]
            assert inc["decisions"][0]["title"] == "Roll staging back to yesterday's release?"
            assert inc["decisions"][0]["recommended"] == "Rotate the secret"

            bg = (await client.get("/api/drives/ask-32")).json()
            assert [d["id"] for d in bg["decisions"]] == ["dec-36"]
            assert any(b.get("kind") == "visual" and b.get("visual") == "chart" for b in bg["decisions"][0]["card_blocks"])
            assert any(r["id"] == "run-37" for r in bg["running"])

            q = (await client.get("/api/drives/ask-1")).json()
            assert len(q["approvals"]) == 1 and q["approvals"][0]["id"] == "acme/queue#412"
            app_id = q["approvals"][0]["approval"]
            app_res = await client.get(f"/api/drives/ask-1/lanes/lane-queue/approval?id={quote(app_id, safe='')}")
            assert app_res.status_code == 200 and app_res.json()["actions"] == ["approve", "hold"]

            for pid in (f"page-{inc_dec_id}", "page-dec-36"):
                pg_res = await client.get(f"/api/pages/{pid}")
                assert pg_res.status_code == 200 and '<script type="application/json" id="ccu-page">' in pg_res.text
        assert list(prod_home.iterdir()) == []
    finally:
        t1.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t1

    # 2. Scenario with authored page + inline page/URL links resolves links and isolates preview writes.
    link_home = tmp_path / "links"
    link_home.mkdir()
    linked = Scenario(
        name="linked",
        events=[{"kind": "owner.said", "subject": "C1/1.0", "data": {"text": "review rollout", "channel": "C1"}}],
        judge=[{"lane": "lane-notes", "channel": "C1"}],
        turns=[
            {
                "role": "owner",
                "calls": [
                    {
                        "kind": "page",
                        "subject": "lane-notes",
                        "data": {
                            "page": "page-lane-notes",
                            "title": "Rollout Notes",
                            "blocks": [{"kind": "text", "text": "Canary metrics are green."}],
                        },
                    },
                    {
                        "kind": "decide",
                        "subject": "ask-1",
                        "data": {
                            "doc": {
                                "title": "Proceed with rollout?",
                                "blocks": [
                                    {
                                        "kind": "text",
                                        "text": "See {page-lane-notes|rollout notes} and {https://example.com/spec|spec}.",
                                    },
                                    {
                                        "kind": "options",
                                        "options": [{"label": "Ship"}, {"label": "Hold"}],
                                        "recommended": "Ship",
                                        "reason": "Canary metrics are green.",
                                    },
                                ],
                            }
                        },
                    },
                ],
            }
        ],
    )
    t2, base2 = await start_shown(linked, link_home)
    try:
        assert len(web_hosts) == 2 and isinstance(web_hosts[1], Drives)
        orig_log_bytes = (link_home / "log.db").read_bytes()
        async with httpx.AsyncClient(base_url=base2) as client:
            tok_m = re.search(r'<meta name="ccu-token" content="([^"]+)">', (await client.get("/")).text)
            assert tok_m is not None
            token = tok_m[1]
            detail = (await client.get("/api/drives/ask-1")).json()
            dec = detail["decisions"][0]
            assert dec["links"]["page-lane-notes"] == "/api/pages/page-lane-notes?drive=ask-1"
            assert dec["links"]["https://example.com/spec"] == "https://example.com/spec"
            pg_html = await client.get("/api/pages/page-lane-notes")
            assert pg_html.status_code == 200 and "Rollout Notes" in pg_html.text and "Canary metrics are green." in pg_html.text

            ans = await client.post(
                "/api/answers",
                headers={"X-CCU-Token": token, "Origin": base2.rstrip("/")},
                json={
                    "drive": "ask-1",
                    "id": dec["id"],
                    "option_id": dec["options"][0]["id"],
                    "revision": dec["revision"],
                    "request_id": "sim-preview-req-1",
                },
            )
            assert ans.status_code == 200 and ans.json()["saved"] is True and ans.json()["label"] == "Ship"
        assert (link_home / "log.db").read_bytes() == orig_log_bytes
        assert list(prod_home.iterdir()) == []
    finally:
        t2.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t2


async def test_live_shot_captures_scoped_drive_dashboard_with_visuals_and_links(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat.daemon import Drives

    seen_hosts: list[Any] = []
    seen_captures: list[tuple[str, str, str]] = []
    real_web, real_capture = live.Web, picture.capture

    def spy_web(daemon: Any, *a: Any, **kw: Any) -> Any:
        seen_hosts.append(daemon)
        return real_web(daemon, *a, **kw)

    async def spy_capture(url: str, profile: Path, **kw: Any) -> tuple[str, bytes]:
        dom, png = await real_capture(url, profile, **kw)
        seen_captures.append((url, kw.get("wait", ""), dom))
        return dom, png

    monkeypatch.setattr(live, "Web", spy_web)
    monkeypatch.setattr(picture, "capture", spy_capture)

    arch = {
        "arch": 1,
        "name": "handover",
        "title": "Dual-write during handover",
        "nodes": [
            {"id": "api", "kind": "service", "name": "API", "role": "Handles writes"},
            {"id": "new", "kind": "store", "name": "New store", "role": "Stores claims", "medium": "disk"},
        ],
        "edges": [{"from": "api", "to": "new", "kind": "sync", "label": "writes"}],
    }
    doc = {
        "title": "Move claims writes to the new store?",
        "blocks": [
            {"kind": "story", "happened": "Shadow writes passed parity.", "matters": "Cutover unblocks retirement."},
            {"kind": "text", "text": "Review {https://example.com/runbook|the cutover runbook} before picking."},
            {"kind": "visual", "visual": "arch", "caption": "Write path", "source": json.dumps(arch)},
            {
                "kind": "options",
                "recommended": "Dual-write",
                "reason": "Reversible during verification.",
                "options": [
                    {"label": "Dual-write", "detail": "Write both stores briefly."},
                    {"label": "Cut over", "detail": "Switch immediately."},
                ],
            },
        ],
    }

    out = await live.shot(doc, tmp_path, "page-dec-3")
    assert out == tmp_path / "shot.png" and out.is_file()
    assert out.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    assert len(seen_hosts) == 1 and isinstance(seen_hosts[0], Drives)
    assert len(seen_captures) == 1
    url, wait_expr, dom = seen_captures[0]
    assert url.endswith("#/drives/ask-1") and wait_expr == live.SCOPED_READY
    m = picture.DRAWN.search(dom)
    assert m is not None and picture.SIZE.fullmatch(m[1]) is not None
    assert "Move claims writes to the new store?" in dom
    assert "<cc-page" in dom and 'data-cc-page="dashboard"' in dom
    assert "Dual-write" in dom and "Cut over" in dom
