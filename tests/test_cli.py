from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import select
import signal
import socket
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path
from typing import Any

import click
import httpx
import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, config, drive, effects, intake, pages, run, spend, web
from cc_unichat import daemon as daemon_mod
from cc_unichat.changes import Approval, Change
from cc_unichat.cli import main
from cc_unichat.daemon import NAMELESS, STARTING, Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Lane, Run, State, Task, Wait, until
from tests.test_reduce import Story
from tests.test_run import ticking
from tests.test_spend import lane


def test_the_suite_starts_out_of_reach_of_any_live_daemon() -> None:
    assert [name for name in os.environ if name.startswith("CCU_")] == []
    assert cli.HOME.is_relative_to("/tmp") and cli.HOME.parent.name.startswith("ccu-state-")


def test_help_lists_the_tools() -> None:
    result = CliRunner().invoke(main, ["--help"])
    assert result.exit_code == 0
    assert {"say", "decide", "task", "ask", "stop", "ruling", "show", "daemon"} <= set(result.output.split())


def test_owner_usage_say_line_names_block_kinds_and_when_to_use_a_visual() -> None:
    say_line = next(line for line in cli.usage().splitlines() if line.startswith("ccu say "))
    assert not say_line.endswith("...")
    for token in (
        "text",
        "table",
        "status",
        "visual",
        "arch",
        "mermaid",
        "chart",
        "compare",
        "flow",
        "before and after",
    ):
        assert token in say_line


def test_owner_usage_includes_exact_head_change_ready_and_hold() -> None:
    change_line = next(line for line in cli.usage().splitlines() if line.startswith("ccu change "))
    assert not change_line.endswith("...")
    for token in ("ccu change PR", "[--head TEXT]", "[--hold TEXT]", "[--ready]", "--hold WHY", "--head SHA --ready"):
        assert token in change_line
    assert "ccu change " not in cli.usage(*run.PROFILES["role"]["side"]["verbs"])
    assert "ccu change " not in cli.usage("problem", "tell")


def test_every_drive_command_help_names_each_field_the_schema_accepts() -> None:
    defs = drive.SCHEMA["$defs"]
    for name in ("check", "start", "revise"):
        text = CliRunner().invoke(cli.main, ["drive", name, "--help"]).output
        for part in ("kind_fields", "item_base", "criterion", "check"):
            assert all(re.search(rf"\b{field}\b", text) for field in defs[part]["properties"]), (name, part)


def test_owner_usage_page_line_states_the_glance_and_scope_shapes_the_validator_demands() -> None:
    page_line = next(line for line in cli.usage().splitlines() if line.startswith("ccu page "))
    assert not page_line.endswith("...")
    for token in (
        '"glance": {"tone": plain|info|good|warn|bad, "status", "next"}',
        '"items" or "scope" ask:<ask id>|lane:',
    ):
        assert token in page_line
    glance = {"tone": "plain", "status": "Checking", "next": "Rank"}
    page = {"title": "Map", "glance": glance, "blocks": [{"kind": "tasks", "scope": "ask:ask-8800"}]}
    pages.check(page)
    pages.check(page | {"glance": glance | {"tone": "info"}})
    bare_scope = page | {"blocks": [{"kind": "tasks", "scope": "ask-8800"}]}
    for bad in (page | {"glance": glance | {"tone": "urgent"}}, bare_scope):
        with pytest.raises(ValueError):
            pages.check(bad)


def test_cli_decide_replace_sends_replaces_in_event_data(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: sent.append((kind, subject, data)) or {"seq": 9})
    doc = {"title": "Which?", "blocks": [{"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}]}
    result = CliRunner().invoke(main, ["decide", "ask-1", json.dumps(doc), "--replace", "dec-3"])
    assert result.exit_code == 0 and json.loads(result.output) == {"seq": 9, "decision": "dec-3"}
    assert sent == [("decide", "ask-1", {"doc": doc, "replaces": "dec-3"})]
    opened = CliRunner().invoke(main, ["decide", "lane-a", json.dumps(doc)])
    assert opened.exit_code == 0 and json.loads(opened.output) == {"seq": 9, "decision": "dec-9"}
    assert sent[-1] == ("decide", "lane-a", {"doc": doc, "opens": True})


def test_cli_sim_fails_when_no_scenarios_match(tmp_path: Path) -> None:
    result = CliRunner().invoke(main, ["sim", str(tmp_path)])
    assert result.exit_code == 2 and "no scenarios" in result.output


def test_cli_sim_live_with_path_skips_layer_scenarios(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    one = tmp_path / "live" / "one.toml"
    one.parent.mkdir()
    one.write_text('[[posts]]\nrow = "r1"\n')
    played: list[str] = []

    async def fake_prefix() -> int:
        return 42

    async def fake_run(text: str, runs: int) -> tuple[list[str], str]:
        played.append(text)
        return [], "ok"

    monkeypatch.setattr(
        config,
        "listed",
        lambda folder: ["scenarios/live/layer.toml"] if folder == "scenarios/live" else ["criteria/voice.toml"],
    )
    monkeypatch.setattr(config, "raw", lambda path: '[[posts]]\nrow = "layer"\n')
    monkeypatch.setattr(cli, "prefix_tokens", fake_prefix)
    monkeypatch.setattr(cli, "run", fake_run)
    result = CliRunner().invoke(main, ["sim", "--live", str(one)])
    assert result.exit_code == 0
    assert played == ['[[posts]]\nrow = "r1"\n']
    assert "pass  one  ok" in result.output and "layer" not in result.output


def test_cli_context_put_forwards_read_commit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    note = tmp_path / "notes.md"
    note.write_text("# Notes\n")
    result = CliRunner().invoke(main, ["context", "put", str(note), "--lane", "lane-a", "--read", "abc1234"])
    assert result.exit_code == 0
    assert sent == [("context.put", "lane-a", {"read": "abc1234", "name": "notes.md", "text": "# Notes\n"})]
    piped = CliRunner().invoke(main, ["context", "put", "-", "--lane", "lane-a", "--read", "abc1234"], input="# New\n")
    assert piped.exit_code == 0 and sent[-1][2] == {"read": "abc1234", "name": "notes.md", "text": "# New\n"}
    assert CliRunner().invoke(main, ["context", "put", str(note)]).exit_code == 0 and sent[-1][2]["read"] == ""
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    who = ("-c", "user.name=t", "-c", "user.email=t@example.com")
    subprocess.run(["git", "-C", str(tmp_path), *who, "commit", "-q", "--allow-empty", "-m", "read"], check=True)
    head = subprocess.run(["git", "-C", str(tmp_path), "rev-parse", "HEAD"], capture_output=True, text=True).stdout
    assert (
        CliRunner().invoke(main, ["context", "put", str(note)]).exit_code == 0 and sent[-1][2]["read"] == head.strip()
    )
    assert (
        CliRunner().invoke(main, ["context", "put", "-"], input="# New\n").exit_code == 0 and sent[-1][2]["read"] == ""
    )


def test_cli_ask_batch_and_show_list_send_expected_events(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    assert CliRunner().invoke(main, ["ask", "lane-a", "Start the drive"]).exit_code == 0
    assert CliRunner().invoke(main, ["task", "ask-1", "Research A", "--role", "research"]).exit_code == 0
    assert CliRunner().invoke(main, ["show", "lane-a", "--list"]).exit_code == 0
    assert CliRunner().invoke(main, ["show", "--list"]).exit_code == 0
    assert CliRunner().invoke(main, ["lane", "lane-a", "--brief", "Plan A", "--fresh"]).exit_code == 0
    assert CliRunner().invoke(main, ["lane", "lane-a", "--brief", "Plan B"]).exit_code == 0
    assert CliRunner().invoke(main, ["ask", "lane-child", "Own storage", "--parent", "ask-1"]).exit_code == 0
    bad_from = CliRunner().invoke(main, ["ask", "lane-child", "Own storage", "--from", "ask-1"])
    assert bad_from.exit_code == 2 and "--from" in bad_from.output
    assert CliRunner().invoke(main, ["ask-parent", "ask-5", "Which table?"]).exit_code == 0
    assert CliRunner().invoke(main, ["forward-to-parent", "chg-1", "PR open"]).exit_code == 0
    assert CliRunner().invoke(main, ["forward-to-parent", "ask-5", "All done", "--done"]).exit_code == 0
    assert CliRunner().invoke(main, ["reply", "task-7", "Keep legacy"]).exit_code == 0
    done_needs = {"fyi": True, "ref": "ask-5", "done": True}
    assert sent == [
        ("lane.asked", "lane-a", {"text": "Start the drive"}),
        ("task", "ask-1", {"brief": "Research A", "role": "research"}),
        ("show", "lane-a", {"list": True}),
        ("show", "", {"list": True}),
        ("lane.configured", "lane-a", {"brief": "Plan A", "fresh": True}),
        ("lane.configured", "lane-a", {"brief": "Plan B"}),
        ("lane.asked", "lane-child", {"text": "Own storage", "parent": "ask-1"}),
        ("task", "ask-5", {"brief": "Which table?", "role": "parent"}),
        ("task", "chg-1", {"brief": "PR open", "role": "parent", "needs": {"fyi": True, "ref": "chg-1"}}),
        ("task", "ask-5", {"brief": "All done", "role": "parent", "needs": done_needs}),
        ("task.stopped", "task-7", {"why": "Keep legacy"}),
    ]


def test_cli_ledger_forwards_on_action_verbs_and_lane(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: sent.append((kind, subject, data)) or {"seq": 4})
    say_doc = json.dumps({"blocks": [{"kind": "text", "text": "on it"}]})
    dec_doc = json.dumps(
        {"title": "Pick?", "blocks": [{"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}]}
    )
    calls = [
        ["say", "ask-1", say_doc, "--ledger", "said update"],
        ["decide", "ask-1", dec_doc, "--ledger", "asked choice"],
        ["task", "ask-1", "Build PR", "--ledger", "queued build"],
        ["change", "o/r#1", "--head", "abc1234", "--ledger", "reported PR"],
        ["ask", "lane-a", "Start drive", "--ledger", "opened ask"],
        ["ruling", "lane-a", "keep small", "--source", "ask-1", "--ledger", "recorded ruling"],
        ["lane", "lane-a", "--ledger", "standalone note"],
    ]
    for argv in calls:
        result = CliRunner().invoke(main, argv)
        assert result.exit_code == 0, (argv, result.output)
    assert [(k, s, d.get("ledger")) for k, s, d in sent] == [
        ("say", "ask-1", "said update"),
        ("decide", "ask-1", "asked choice"),
        ("task", "ask-1", "queued build"),
        ("change.reported", "o/r#1", "reported PR"),
        ("lane.asked", "lane-a", "opened ask"),
        ("ruling", "lane-a", "recorded ruling"),
        ("lane.configured", "lane-a", "standalone note"),
    ]
    bare = CliRunner().invoke(main, ["lane", "lane-a"])
    assert bare.exit_code == 2 and "--ledger" in bare.output


def test_cli_steer_ledger_and_supersede_brief_preserve_provenance_and_order(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, Any]] = []
    monkeypatch.setattr(
        cli, "rpc", lambda kind, subject, **data: events.append(("rpc", (kind, subject, data))) or {"seq": 9}
    )
    monkeypatch.setattr(
        cli,
        "subprocess",
        type(
            "Sub",
            (),
            {"run": staticmethod(lambda argv, check=False: events.append(("cci", (list(argv), check))))},
        ),
    )
    runner = CliRunner()

    plain = runner.invoke(main, ["steer", "lane-a", "Check PR #12"])
    assert plain.exit_code == 0 and plain.output == ""
    assert events == [
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu",
                    "Check PR #12",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    with_ledger = runner.invoke(main, ["steer", "lane-a@ccu", "Use DAG dispatch", "--ledger", "Operator: use DAG"])
    assert with_ledger.exit_code == 0 and with_ledger.output == ""
    assert events == [
        ("rpc", ("lane.configured", "lane-a", {"ledger": "Operator: use DAG"})),
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu",
                    "Use DAG dispatch",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    superseded = runner.invoke(
        main,
        [
            "steer",
            "lane-a",
            "Withdraw serial brief",
            "--supersede-brief",
            "--ledger",
            "Operator: withdrew serial brief",
        ],
    )
    assert superseded.exit_code == 0 and superseded.output == ""
    assert events == [
        (
            "rpc",
            ("lane.configured", "lane-a", {"brief": "", "fresh": True, "ledger": "Operator: withdrew serial brief"}),
        ),
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu",
                    "Withdraw serial brief",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    replaced = runner.invoke(
        main,
        ["steer", "lane-a", "Switch to DAG", "--brief", "Phase 2: DAG", "--ledger", "Operator: replaced brief"],
    )
    assert replaced.exit_code == 0 and replaced.output == ""
    assert events == [
        (
            "rpc",
            (
                "lane.configured",
                "lane-a",
                {"brief": "Phase 2: DAG", "fresh": True, "ledger": "Operator: replaced brief"},
            ),
        ),
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu",
                    "Switch to DAG",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    fresh_only = runner.invoke(main, ["steer", "lane-a", "Reset", "--fresh", "--ledger", "Operator: fresh"])
    assert fresh_only.exit_code == 0 and fresh_only.output == ""
    assert events[0] == ("rpc", ("lane.configured", "lane-a", {"fresh": True, "ledger": "Operator: fresh"}))
    assert events[1][0] == "cci" and events[1][1][0][-1] == "Reset"

    events.clear()
    cleared_brief = runner.invoke(main, ["steer", "lane-a", "Clear", "--brief", ""])
    assert cleared_brief.exit_code == 0 and cleared_brief.output == ""
    assert events[0] == ("rpc", ("lane.configured", "lane-a", {"brief": "", "fresh": True}))
    assert events[1][0] == "cci" and events[1][1][0][-1] == "Clear"

    events.clear()

    def refuse(*_a: Any, **_kw: Any) -> Any:
        raise click.ClickException("lane-a is outside this run's lane")

    monkeypatch.setattr(cli, "rpc", refuse)
    failed = runner.invoke(main, ["steer", "lane-a", "Blocked", "--ledger", "no"])
    assert failed.exit_code == 1 and "outside this run's lane" in failed.output and events == []

    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    assert runner.invoke(main, ["lane", "lane-a", "--supersede-brief"]).exit_code == 0
    assert runner.invoke(main, ["lane", "lane-a", "--supersede-brief", "--ledger", "Operator: cleared"]).exit_code == 0
    assert runner.invoke(main, ["lane", "lane-a", "--supersede-brief", "--brief", "Phase 2"]).exit_code == 0
    assert runner.invoke(main, ["lane", "lane-a", "--brief", ""]).exit_code == 0
    assert sent == [
        ("lane.configured", "lane-a", {"brief": "", "fresh": True}),
        ("lane.configured", "lane-a", {"brief": "", "fresh": True, "ledger": "Operator: cleared"}),
        ("lane.configured", "lane-a", {"brief": "Phase 2", "fresh": True}),
        ("lane.configured", "lane-a", {"brief": ""}),
    ]
    steer_help = runner.invoke(main, ["steer", "--help"]).output
    assert all(flag in steer_help for flag in ("--ledger", "--brief", "--supersede-brief", "--fresh"))
    assert "--supersede-brief" in cli.usage("lane")


def test_cli_change_normalizes_pr_urls_and_keeps_usage_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))
    url = "https://github.com/yasyf/cc-unichat/pull/291"
    for argv in (
        ["change", url, "--head", "abc1234"],
        ["change", f"{url}/", "--head", "abc1234"],
        ["change", "yasyf/cc-unichat#291", "--head", "abc1234"],
        ["change", url, "--head", "abc1234", "--port-of", "https://github.com/o/r/pull/12"],
    ):
        result = CliRunner().invoke(main, argv)
        assert result.exit_code == 0, (argv, result.output)
    assert sent == [
        ("change.reported", "yasyf/cc-unichat#291", {"head": "abc1234"}),
        ("change.reported", "yasyf/cc-unichat#291", {"head": "abc1234"}),
        ("change.reported", "yasyf/cc-unichat#291", {"head": "abc1234"}),
        ("change.reported", "yasyf/cc-unichat#291", {"head": "abc1234", "port_of": "o/r#12"}),
    ]
    bad = CliRunner().invoke(main, ["change", "https://github.com/o/r/issues/12", "--head", "abc1234"])
    bad_port = CliRunner().invoke(
        main, ["change", "o/r#1", "--head", "abc1234", "--port-of", "https://evil.com/o/r/pull/12"]
    )
    assert bad.exit_code == 2 and bad_port.exit_code == 2 and len(sent) == 4
    assert "[--port-of TEXT]" in cli.usage("change")


@pytest.mark.anyio
async def test_budget_released_remote_run_gets_ccu_url_at_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Log(tmp_path / "log.db")
    state, now = State(), time.time()
    for kind, subject, data in (
        ("budget.configured", spend.BUDGET, spend.DEFAULT | {"ceilings": {"0": 10.0, "1": 10.0, "2": 1.0}}),
        ("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        ("run.alive", "run-3", {"dollars": 1.0}),
        ("task", "ask-2", {"brief": "ship it"}),
    ):
        state, _ = log.append(state, now, kind, subject, data)
    assert [r.id for r in state.live(Run) if r.held is not None] == ["run-5"]
    log.db.execute("delete from outbox")
    log.db.close()

    (tmp_path / "config.toml").write_text(
        'owner = "U1"\n[remote]\ncommand = ["cc-remote"]\n[budget.ceilings]\n"0" = 10.0\n"1" = 10.0\n"2" = 100.0\n'
    )

    seen: list[list[str]] = []
    launched = asyncio.Event()
    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    real_start, real_daemon = asyncio.start_server, cli.Daemon

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def slow_tailscale() -> dict[str, Any]:
        await asyncio.sleep(0.05)
        return {"name": "box.ts.net", "addresses": [], "login": "me", "https": False}

    async def fake_output(*argv: str) -> bytes:
        if argv[1:3] == ("pool", "claim"):
            return json.dumps({"workspace": "w-1", "machine": "m-1"}).encode()
        return b""

    def fake_detach(
        argv: list[str], stream: Path, body: bytes, gate: Path, env: Any, trees: Any, record: Any = None
    ) -> int:
        if "CCU_RUN=run-5" in argv:
            seen.append(argv)
            launched.set()
        return 12345

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)
        daemons.append(daemon)
        return daemon

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {"run.start": run.start})
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(effects, "URL", None)
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", slow_tailscale)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "detach", fake_detach)
    monkeypatch.setattr(asyncio, "start_server", start_server)

    task = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(launched.wait(), 5.0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()

    assert {"CCU_RUN=run-5", f"CCU_URL=http://box:{web.PORT}/"} <= set(seen[0])


@pytest.mark.anyio
async def test_cli_stop_refuses_non_tasks_and_other_lanes_and_stops_its_own_while_the_owner_stops_any(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    stopped: list[str] = []

    async def react(id: str, effect: Effect, state: State) -> Outcome:
        return "reacted", effect.data["ref"], {}

    async def route(id: str, effect: Effect, state: State) -> Outcome:
        lane = "lane-a" if state[effect.data["about"]].words == "fix a" else "lane-b"
        return "judge.answered", effect.data["about"], {"question": "route", "lane": lane}

    async def started(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    async def stop_run(id: str, effect: Effect, state: State) -> Outcome:
        stopped.append(effect.data["run"])
        return "run.ended", effect.data["run"], {"outcome": "stopped"}

    async def titled(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(
        Log(tmp_path / "log.db"),
        {"react": react, "judge": route, "run.start": started, "run.stop": stop_run, "title": titled},
    )

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    daemon.submit("owner.said", "C1/1.0", {"text": "fix a", "channel": "C1"})
    daemon.submit("owner.said", "C2/1.0", {"text": "fix b", "channel": "C2"})
    await drain()
    ask_a = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")
    ask_b = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-b")
    owner_a = next(r.id for r in daemon.state.live(Run) if r.lane == "lane-a" and r.role == "owner")
    daemon.submit("task", ask_a, {"brief": "work a"})
    daemon.submit("task", ask_b, {"brief": "work b"})
    await drain()
    task_a = next(t.id for t in daemon.state.of(Task) if t.lane == "lane-a")
    task_b = next(t.id for t in daemon.state.of(Task) if t.lane == "lane-b")
    run_a = next(r.id for r in daemon.state.live(Run) if r.about == task_a)
    run_b = next(r.id for r in daemon.state.live(Run) if r.about == task_b)

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            not_task = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop", ask_a, "not a task"], env={"CCU_RUN": owner_a}
            )
            missing = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop", "task-999", "gone"], env={"CCU_RUN": owner_a}
            )
            other_lane = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop", task_b, "wrong lane"], env={"CCU_RUN": owner_a}
            )
            assert not_task.exit_code == 1 and not_task.output.strip() == f"Error: {ask_a} is not a task"
            assert missing.exit_code == 1 and missing.output.strip() == f"Error: {NAMELESS.format('task-999')}"
            assert other_lane.exit_code == 1
            assert other_lane.output.strip() == f"Error: {task_b} is outside this run's lane"
            remote = {"kind": "task.stopped", "subject": task_b, "data": {"run": None, "why": "remote, no run"}}
            assert daemon.answer(remote, local=False) == {"refused": f"{task_b} is outside this run's lane"}
            assert daemon.state[task_a].open and daemon.state[task_b].open and stopped == []

            ok = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["stop", task_a, "owner undid dec"], env={"CCU_RUN": owner_a}
            )
            assert ok.exit_code == 0 and "seq" in json.loads(ok.output)
            await drain()
            assert not daemon.state[task_a].open and daemon.state[task_a].outcome == "stopped"
            assert daemon.state[task_a].why == "owner undid dec"
            assert not daemon.state[run_a].open and daemon.state[run_a].outcome == "stopped"
            assert stopped == [run_a]
            assert daemon.state[task_b].open and daemon.state[run_b].open

            owner = await asyncio.to_thread(CliRunner().invoke, cli.main, ["stop", task_b, "owner stopped it"], env={})
            assert owner.exit_code == 0 and "seq" in json.loads(owner.output)
            await drain()
            assert not daemon.state[task_b].open and daemon.state[task_b].why == "owner stopped it"
            assert not daemon.state[run_b].open and stopped == [run_a, run_b]
            assert daemon.state.defects == {}
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_cli_fails_loudly_when_daemon_drops_the_request(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)

    async def drop(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readline()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_unix_server(drop, tmp_path / "ccu.sock"):
        result = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"])
    assert result.exit_code == 1
    assert "daemon dropped the request" in result.output


@pytest.mark.anyio
async def test_context_put_by_overrides_caller_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    note = tmp_path / "RS-note.md"
    note.write_text("---\nkind: research\n---\n# Note\n")
    seen: list[dict[str, Any]] = []

    async def capture(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        seen.append(json.loads((await reader.readline()).decode()))
        writer.write(b'{"seq": 1}\n')
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_unix_server(capture, tmp_path / "ccu.sock"):
        result = await asyncio.to_thread(
            CliRunner().invoke,
            cli.main,
            ["context", "put", str(note), "--lane", "lane-a", "--by", "run-1092"],
            env={"CCU_RUN": "run-1157"},
        )
    assert result.exit_code == 0
    assert seen[0]["kind"] == "context.put" and seen[0]["data"]["run"] == "run-1092"


@pytest.mark.anyio
async def test_cli_show_prints_live_summary_and_json_returns_raw_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1000.0)
    pr_id, app_id = "yasyf/cc-unichat#42", "yasyf/cc-unichat#42@abc1234"
    daemon.state = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Lane(id="lane-idle", wait=OWNER, channel="C2"),
        Ask(id="ask-1", wait=until("task-3", "task-4", "dec-6", pr_id), words="fix show", source="C1/1", lane="lane-a"),
        Run(
            id="run-1",
            wait=None,
            role="owner",
            about="lane-a",
            lane="lane-a",
            host="local",
            started=100.0,
            finished=200.0,
            outcome="ok",
        ),
        Run(
            id="run-2",
            wait=None,
            role="builder",
            about="task-0",
            lane="lane-a",
            host="sprite-old",
            stream="/s/2.jsonl",
            started=120.0,
            finished=240.0,
            outcome="ok",
        ),
        Task(id="task-3", wait=until("run-3"), ask="ask-1", lane="lane-a", brief="Build parser", role="builder"),
        Run(
            id="run-3",
            wait=Wait(deadline=1600.0),
            role="builder",
            about="task-3",
            lane="lane-a",
            host="sprite-7",
            workspace="pool-7",
            started=700.0,
        ),
        Task(
            id="task-4",
            wait=until("run-3"),
            ask="ask-1",
            lane="lane-a",
            brief="Add live summary\nDetails",
            role="implement",
        ),
        Task(id="task-5", wait=until("run-5"), ask="ask-1", lane="lane-a", brief="Check logs", role="research"),
        Run(
            id="run-5", wait=until(spend.BUDGET), role="research", about="task-5", lane="lane-a", held={"run": "run-5"}
        ),
        Decision(id="dec-6", wait=OWNER, ask="ask-1", lane="lane-a", doc={"title": "Pick runner", "blocks": []}),
        Decision(
            id="dec-7", wait=None, ask="ask-1", lane="lane-a", answer="Yes", doc={"title": "Old choice", "blocks": []}
        ),
        Change(
            id=pr_id,
            wait=until(app_id),
            repo="yasyf/cc-unichat",
            number=42,
            ask="ask-1",
            lane="lane-a",
            head="abc1234",
            active=900.0,
            title="Fix show output",
            approval=app_id,
        ),
        Approval(id=app_id, wait=OWNER, ask="ask-1", lane="lane-a", doc={"title": "", "blocks": []}, change=pr_id),
    )
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            bare = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"])
            raw = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "--json"])
            one = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "dec-6"])
            listed = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "--list"])
    finally:
        daemon.log.db.close()

    assert bare.exit_code == 0 and not bare.output.lstrip().startswith("{")
    for absent in ("run-1", "run-2", "dec-7", "Old choice", "lane-idle"):
        assert absent not in bare.output
    assert "Lanes (1):\n  lane-a  waiting:" in bare.output
    assert "Running (1):\n  run-3  builder  lane-a  5m  sprite-7 (pool-7)" in bare.output
    assert "Queued (2):" in bare.output
    assert "  task-4  implement  lane-a  Add live summary" in bare.output
    assert "  run-5  research  lane-a  held (spend, task-5)" in bare.output
    assert "Open cards (2):" in bare.output
    assert "  dec-6  decision  lane-a  Pick runner" in bare.output
    assert "  yasyf/cc-unichat#42  pr  lane-a  Fix show output" in bare.output

    assert raw.exit_code == 0
    assert json.loads(raw.output) == spend.hosts(daemon.state, 1000.0)
    assert json.loads(raw.output)["released"] == 1
    assert json.loads(raw.output)["held"] == ["run-5"]
    assert [r["run"] for r in json.loads(raw.output)["local"]] == ["run-1"]

    assert one.exit_code == 0 and json.loads(one.output)["id"] == "dec-6"
    assert listed.exit_code == 0 and json.loads(listed.output) == {"lane-a": "Lane open", "lane-idle": "Lane open"}


@pytest.mark.anyio
async def test_cli_spend_prints_a_short_summary_and_json_returns_the_full_rollup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    story = Story()
    story("budget.configured", spend.BUDGET, **spend.DEFAULT | {"ceilings": {"0": 100.0, "1": 100.0, "2": 12.0}})
    for n in range(1, 13):
        lane(story, n)
        story("run.ended", f"run-{story.state.seq}", outcome="ok", dollars=float(n), model="opus")
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 0.0)
    daemon.state = story.state
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            bare = await asyncio.to_thread(CliRunner().invoke, cli.main, ["spend"])
            raw = await asyncio.to_thread(CliRunner().invoke, cli.main, ["spend", "--json"])
    finally:
        daemon.log.db.close()

    assert raw.exit_code == 0
    assert json.loads(raw.output) == json.loads(json.dumps(spend.summary(story.state, 0.0), default=sorted))
    assert len(json.loads(raw.output)["by"]["ask"]) == 12

    assert bare.exit_code == 0 and not bare.output.lstrip().startswith("{")
    lines = bare.output.splitlines()
    assert lines[:6] == [
        f"Spend {spend.today(0.0, spend.DEFAULT['zone'])}: $78.00",
        "Ceilings:",
        "  incident  $0.00 / $100.00",
        "  priority  $0.00 / $100.00",
        "  other  $78.00 / $12.00  OVER",
        f"  meta  $0.00 / ${0.15 * 12:,.2f}",
    ]
    lanes = lines[lines.index("By lane (12):") + 1 : lines.index("By role:")]
    assert lanes[:2] == ["  lane-12  $12.00", "  lane-11  $11.00"]
    assert lanes[10:] == ["  +2 more  $3.00"] and len(lanes) == 11
    assert lines[lines.index("By role:") + 1] == "  owner  $78.00"
    assert lines[lines.index("By model:") + 1] == "  opus  $78.00"
    assert lines[-3:] == ["Per merged change: -", "Per answered ask: -", "Meta share: 0%"]
    assert "ask-" not in bare.output


@pytest.mark.anyio
async def test_cli_log_prints_the_rows_a_subject_kind_text_and_range_pick_oldest_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 0.0)
    for n in range(1, 6):
        daemon.submit("reacted", f"run-{n % 2}", {"error": f"TimeoutError({n})"})
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):

            async def logged(*args: str) -> list[dict[str, Any]]:
                out = await asyncio.to_thread(CliRunner().invoke, cli.main, ["log", *args])
                assert out.exit_code == 0, out.output
                return [json.loads(line) for line in out.output.splitlines()]

            every = await logged("--kind", "reacted")
            about = await logged("run-1", "--limit", "2")
            said = await logged("--text", "TimeoutError(4)")
            ranged = await logged("--after", str(every[1]["seq"]), "--before", str(every[4]["seq"]))
            none = await logged("--kind", "owner.said")
    finally:
        daemon.log.db.close()

    assert [e["data"]["error"] for e in every] == [f"TimeoutError({n})" for n in range(1, 6)]
    assert [e["data"]["error"] for e in about] == ["TimeoutError(3)", "TimeoutError(5)"]
    assert [e["subject"] for e in said] == ["run-0"]
    assert [e["data"]["error"] for e in ranged] == ["TimeoutError(3)", "TimeoutError(4)"]
    assert none == []


@pytest.mark.anyio
async def test_cli_task_and_say_validate_and_pass_eta(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.setattr(cli.time, "time", lambda: 1_800_000_000.0)
    seen: list[dict[str, Any]] = []

    async def capture(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        seen.append(json.loads((await reader.readline()).decode()))
        writer.write(b'{"seq": 1}\n')
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    doc = json.dumps({"blocks": [{"kind": "text", "text": "Running spike, lands at 5 PM."}]})
    async with await asyncio.start_unix_server(capture, tmp_path / "ccu.sock"):
        r1 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["task", "ask-1", "spike", "--eta", "1800001800"])
        r2 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["say", "ask-1", doc, "--eta", "20m"])
        r3 = await asyncio.to_thread(CliRunner().invoke, cli.main, ["task", "ask-1", "spike2", "--eta", "1.5h"])
        bad_past = await asyncio.to_thread(CliRunner().invoke, cli.main, ["say", "ask-1", doc, "--eta", "1799999900"])
        bad_small = await asyncio.to_thread(CliRunner().invoke, cli.main, ["say", "ask-1", doc, "--eta", "20"])
        bad_ms = await asyncio.to_thread(CliRunner().invoke, cli.main, ["say", "ask-1", doc, "--eta", "1800001800000"])
        bad_zero = await asyncio.to_thread(CliRunner().invoke, cli.main, ["say", "ask-1", doc, "--eta", "0m"])
        bad_word = await asyncio.to_thread(CliRunner().invoke, cli.main, ["task", "ask-1", "s", "--eta", "soon"])
        bad_both = await asyncio.to_thread(
            CliRunner().invoke, cli.main, ["task", "ask-1", "cb", "--at", "1800001800", "--eta", "20m"]
        )
        checkback = await asyncio.to_thread(CliRunner().invoke, cli.main, ["task", "ask-1", "cb", "--at", "40m"])
        bad_at = await asyncio.to_thread(CliRunner().invoke, cli.main, ["task", "ask-1", "cb", "--at", "1799999900"])
    assert r1.exit_code == 0 and r2.exit_code == 0 and r3.exit_code == 0
    assert seen[0]["kind"] == "task" and seen[0]["data"]["needs"] == {"eta": 1_800_001_800.0}
    assert seen[1]["kind"] == "say" and seen[1]["data"]["eta"] == 1_800_001_200.0
    assert seen[2]["kind"] == "task" and seen[2]["data"]["needs"] == {"eta": 1_800_005_400.0}
    for bad in (bad_past, bad_small, bad_ms, bad_zero, bad_word, bad_both):
        assert bad.exit_code != 0
    assert "future" in bad_past.output and "future" in bad_small.output
    assert "milliseconds" in bad_ms.output and "positive" in bad_zero.output
    assert "not an ETA" in bad_word.output and "--at and --eta" in bad_both.output
    assert checkback.exit_code == 0 and seen[3]["data"]["at"] == 1_800_002_400.0
    assert bad_at.exit_code != 0 and "future" in bad_at.output


@pytest.mark.anyio
async def test_missing_bun_tallies_defect_and_leaves_daemon_serving(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    site = tmp_path / "site"
    site.mkdir()
    (site / "package.json").write_text(json.dumps({"dependencies": {"cc-ui": "github:yasyf/cc-ui#v0.4.0"}}))
    (site / "bun.lock").write_text("")

    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    defect_seen = asyncio.Event()
    real_start, real_daemon = asyncio.start_server, cli.Daemon

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def no_tailscale() -> None:
        return None

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    async def fake_judge(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "judge.answered", effect.data["about"], {"question": "defect", "cluster": "new"}

    async def missing_bun(*args: Any, **kw: Any) -> None:
        assert len(servers) >= 2 and (tmp_path / "ccu.sock").exists()
        raise FileNotFoundError("bun")

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)

        def watch(before: State, after: State, event: Any) -> None:
            if "effect.failed:ui.install" in after.defects:
                defect_seen.set()

        daemon.watchers.append(watch)
        daemons.append(daemon)
        return daemon

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {"judge": fake_judge})
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", no_tailscale)
    monkeypatch.setattr(pages, "SITE", site)
    monkeypatch.setattr(pages, "MODULES", tmp_path / "ui/node_modules")
    monkeypatch.setattr(pages.anyio, "run_process", missing_bun)
    monkeypatch.setattr(asyncio, "start_server", start_server)

    task = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(defect_seen.wait(), 5.0)
        assert daemons[0].state.defects["effect.failed:ui.install"] == 1
        failed = [e.data["error"] for e in daemons[0].log.events() if e.subject == "ui.install"]
        assert failed == ["FileNotFoundError('bun')"]
        port = servers[0].sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        assert raw.startswith(b"HTTP/1.1 200 OK")
        shown = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"])
        assert shown.exit_code == 0
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()


def test_cli_task_dash_reads_brief_from_stdin(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: sent.append((kind, subject, data)) or {"seq": 11})
    brief = "Review parser migration\n\n" + "\n".join(f"- item {i}: " + ("detail " * 12) for i in range(15)) + "\n"
    result = CliRunner().invoke(
        main,
        ["task", "ask-1", "-", "--role", "review", "--advances", "safety", "--pick", "merge"],
        input=brief,
    )
    assert result.exit_code == 0 and json.loads(result.output) == {"seq": 11}
    assert sent == [("task", "ask-1", {"brief": brief, "role": "review", "advances": "safety", "pick": "merge"})]
    bad = CliRunner().invoke(main, ["task", "ask-1", "-", "--role", "implement"], input=brief)
    assert bad.exit_code != 0 and "--role implement needs --repo" in bad.output and len(sent) == 1
    shown = cli.usage("task")
    assert "ccu task ASK BRIEF [--at ETA]" in shown and "stdin" in shown


@pytest.mark.anyio
async def test_cli_show_returns_full_task_brief_and_run_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    async def started(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    async def titled(id: str, effect: Effect, state: State) -> Outcome:
        return "titled", effect.data["about"], {"title": effect.data["text"][:40]}

    daemon = Daemon(Log(tmp_path / "log.db"), {"run.start": started, "title": titled})

    async def drain() -> None:
        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)

    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "review PR"})
    await drain()
    ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")
    owner_id = next(r.id for r in daemon.state.live(Run) if r.lane == "lane-a" and r.role == "owner")

    long_brief = "Review parser migration\n\n" + "\n".join(f"Section {i}: " + ("brief " * 20) for i in range(25)) + "\n"
    long_result = "Findings\n\n" + "\n".join(f"- Finding {i}: " + ("evidence " * 20) for i in range(25)) + "\n"

    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            queued = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["task", ask_id, "-", "--role", "review"],
                input=long_brief,
                env={"CCU_RUN": owner_id},
            )
            assert queued.exit_code == 0
            await drain()
            task_id = f"task-{json.loads(queued.output)['seq']}"
            run_id = next(r.id for r in daemon.state.of(Run) if r.about == task_id)
            daemon.submit("run.ended", owner_id, {"outcome": "ok", "session": "s-owner"})
            daemon.submit(
                "run.ended",
                run_id,
                {
                    "outcome": "ok",
                    "result": long_result,
                    "tokens": {"m/input": 10},
                    "dollars": 0.25,
                    "session": "s-rev",
                    "offset": 99,
                },
            )
            await drain()
            shown_task = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", task_id])
            shown_run = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", run_id])
    finally:
        pending = list(daemon.running)
        for running_task in pending:
            running_task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()

    assert shown_task.exit_code == 0
    task_doc = json.loads(shown_task.output)
    assert task_doc["id"] == task_id and task_doc["brief"] == long_brief and task_doc["runs"] == [run_id]
    assert shown_run.exit_code == 0
    run_doc = json.loads(shown_run.output)
    assert run_doc["id"] == run_id and run_doc["about"] == task_id and run_doc["result"] == long_result

    check_log = Log(tmp_path / "log.db")
    try:
        replayed = check_log.replay()
    finally:
        check_log.db.close()
    assert replayed[task_id].brief == long_brief and replayed[run_id].result == long_result


@pytest.mark.anyio
async def test_slack_intake_acks_during_slow_replay_and_applies_once_in_order_while_refusing_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = Log(tmp_path / "log.db")
    state, _ = log.append(State(), 1.0, "owner.said", "https://acme.slack.com/archives/C1/p0", {"text": "before"})
    log.db.execute("delete from outbox")
    log.db.execute("delete from state")
    log.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    sock_path = tmp_path / "t.sock"
    link1 = "https://acme.slack.com/archives/C1/p1000000"
    link2 = "https://acme.slack.com/archives/C1/p2000000"
    link4 = "https://acme.slack.com/archives/C1/p4000000"
    frames: list[dict[str, Any]] = [
        {"id": "f-1", "kind": "message", "user": "U1", "channel": "C1", "ts": "1.0", "link": link1, "text": "first"},
        {"id": "f-2", "kind": "message", "user": "U1", "channel": "C1", "ts": "2.0", "link": link2, "text": "second"},
        {
            "id": "f-3",
            "kind": "edit",
            "user": "U1",
            "channel": "C1",
            "ts": "1.0",
            "link": link1,
            "text": "first edited",
            "previous": "first",
        },
    ]
    acks: list[str] = []
    batch_acked, more, after_acked = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def slack_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            assert json.loads(await reader.readline()) == {"op": "subscribe"}
            writer.write(b'{"ok":true}\n')
            await writer.drain()
            while True:
                pending = [f for f in frames if f["id"] not in acks]
                for sent in pending:
                    writer.write(json.dumps(sent).encode() + b"\n")
                    await writer.drain()
                    line = await reader.readline()
                    if not line:
                        return
                    acks.append(json.loads(line)["ack"])
                if {"f-1", "f-2", "f-3"} <= set(acks):
                    batch_acked.set()
                if "f-4" in acks:
                    after_acked.set()
                    return
                more.clear()
                read_eof = asyncio.create_task(reader.readline())
                wait_more = asyncio.create_task(more.wait())
                done, rest = await asyncio.wait({read_eof, wait_more}, return_when=asyncio.FIRST_COMPLETED)
                for t in rest:
                    t.cancel()
                await asyncio.gather(*rest, return_exceptions=True)
                if read_eof in done:
                    return
        except ConnectionError:
            pass
        finally:
            writer.close()

    slack_server = await asyncio.start_unix_server(slack_handle, sock_path)

    replay_entered, release_replay = threading.Event(), threading.Event()
    real_replay, real_start, real_daemon = cli.replay_remembering_sent, asyncio.start_server, cli.Daemon
    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    transport_up, f4_applied = asyncio.Event(), asyncio.Event()

    def slow_replay(replay_log: Log) -> State:
        replay_entered.set()
        release_replay.wait(timeout=10.0)
        return real_replay(replay_log)

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)

        def watch(before: State, after: State, event: Any) -> None:
            if event.kind == "transport.up":
                transport_up.set()
            if event.data.get("frame") == "f-4":
                f4_applied.set()

        daemon.watchers.append(watch)
        daemons.append(daemon)
        return daemon

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        if effect.kind == "react":
            return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}
        if effect.kind == "title":
            return "titled", effect.data["about"], {"title": effect.data["text"][:40]}
        if effect.kind == "judge":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "replay_remembering_sent", slow_replay)
    monkeypatch.setattr(cli, "EXECUTORS", {"react": noop, "title": noop, "judge": noop, "run.start": noop})
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", sock_path)
    monkeypatch.setattr(web, "tailscale", lambda: asyncio.sleep(0, result=None))
    monkeypatch.setattr(asyncio, "start_server", start_server)

    async def call_sock(request: dict[str, Any]) -> dict[str, Any]:
        reader, writer = await asyncio.open_unix_connection(str(tmp_path / "ccu.sock"))
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        reply = json.loads(await reader.readline())
        writer.close()
        return reply

    task = asyncio.create_task(cli.serve())
    try:
        # All three frames are acked while replay is still blocked.
        await asyncio.wait_for(batch_acked.wait(), 5.0)
        assert await asyncio.to_thread(replay_entered.wait, 5.0)
        assert not release_replay.is_set()
        assert acks == ["f-1", "f-2", "f-3"]
        assert daemons and not daemons[0].ready

        # Mid-replay tool calls over both ccu.sock and HTTP /ccu get a clear starting-up refusal.
        assert await call_sock({"kind": "show", "subject": "", "data": {}}) == {"refused": STARTING}
        assert await call_sock({"kind": "ruling", "subject": "x", "data": {"words": "y"}}) == {"refused": STARTING}
        web_port = servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient() as client:
            r = await client.post(f"http://127.0.0.1:{web_port}/ccu", json={"kind": "show", "subject": "", "data": {}})
            assert r.status_code == 403 and r.json() == {"refused": STARTING}
            r = await client.get(f"http://127.0.0.1:{web_port}/history?before=0")
            assert r.status_code == 503 and r.json() == {"error": STARTING}
            with pytest.raises(httpx.RemoteProtocolError):
                await client.get(f"http://127.0.0.1:{web_port}/stream")

        # Release replay, wait for post-replay transport, then deliver a fourth frame.
        release_replay.set()
        await asyncio.wait_for(transport_up.wait(), 5.0)
        frames.append(
            {
                "id": "f-4",
                "kind": "message",
                "user": "U1",
                "channel": "C1",
                "ts": "4.0",
                "link": link4,
                "text": "after replay",
            }
        )
        more.set()
        await asyncio.wait_for(after_acked.wait(), 5.0)
        await asyncio.wait_for(f4_applied.wait(), 5.0)
        daemon = daemons[0]
        assert daemon.ready
        assert daemon.log.queued() == []

        # Verify queued events were applied exactly once, in order, after replay.
        framed = [(e.kind, e.data["frame"]) for e in daemon.log.events() if "frame" in e.data]
        assert framed == [
            ("owner.said", "f-1"),
            ("owner.said", "f-2"),
            ("owner.edited", "f-3"),
            ("owner.said", "f-4"),
        ]
        by_src = {a.source: a.words for a in daemon.state.of(Ask)}
        assert by_src[link1] == "first edited"
        assert by_src[link2] == "second"
        assert by_src[link4] == "after replay"
        assert "seq" in await call_sock({"kind": "ruling", "subject": "x", "data": {"words": "y"}})
    finally:
        release_replay.set()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()
        slack_server.close()


@pytest.mark.anyio
@pytest.mark.usefixtures("quiet_meta")
async def test_slack_messages_acked_before_crash_mid_replay_survive_without_loss_or_duplication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    sock_path = tmp_path / "t.sock"
    link1 = "https://acme.slack.com/archives/C1/p1100000"
    link2 = "https://acme.slack.com/archives/C1/p2200000"
    link3 = "https://acme.slack.com/archives/C1/p3300000"
    frames: list[dict[str, Any]] = [
        {"id": "c-1", "kind": "message", "user": "U1", "channel": "C1", "ts": "1.0", "link": link1, "text": "one"},
        {"id": "c-2", "kind": "message", "user": "U1", "channel": "C1", "ts": "2.0", "link": link2, "text": "two"},
    ]
    acks: list[str] = []
    first_acked, second_acked = asyncio.Event(), asyncio.Event()

    async def slack_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            assert json.loads(await reader.readline()) == {"op": "subscribe"}
            writer.write(b'{"ok":true}\n')
            await writer.drain()
            for sent in [f for f in frames if f["id"] not in acks]:
                writer.write(json.dumps(sent).encode() + b"\n")
                await writer.drain()
                line = await reader.readline()
                if not line:
                    return
                acks.append(json.loads(line)["ack"])
            if {"c-1", "c-2"} <= set(acks):
                first_acked.set()
            if "c-3" in acks:
                second_acked.set()
            await reader.readline()
        except ConnectionError:
            pass
        finally:
            writer.close()

    slack_server = await asyncio.start_unix_server(slack_handle, sock_path)

    release_first = threading.Event()
    real_replay, real_start, real_daemon = cli.replay_remembering_sent, asyncio.start_server, cli.Daemon
    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    c3_applied = asyncio.Event()

    def blocking_replay(replay_log: Log) -> State:
        release_first.wait(timeout=10.0)
        return real_replay(replay_log)

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)
        daemon.watchers.append(lambda _b, _a, ev: c3_applied.set() if ev.data.get("frame") == "c-3" else None)
        daemons.append(daemon)
        return daemon

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        if effect.kind == "react":
            return "reacted", effect.data["ref"], {"emoji": effect.data["emoji"]}
        if effect.kind == "title":
            return "titled", effect.data["about"], {"title": effect.data["text"][:40]}
        if effect.kind == "judge":
            return "judge.answered", effect.data["about"], {"question": "route", "lane": "lane-a", "channel": "C1"}
        return "run.ended", effect.data["run"], {"outcome": "ok"}

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {"react": noop, "title": noop, "judge": noop, "run.start": noop})
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", sock_path)
    monkeypatch.setattr(web, "tailscale", lambda: asyncio.sleep(0, result=None))
    monkeypatch.setattr(asyncio, "start_server", start_server)

    # First run: ack c-1 and c-2 during replay, then crash before replay finishes.
    monkeypatch.setattr(cli, "replay_remembering_sent", blocking_replay)
    first = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(first_acked.wait(), 5.0)
        assert acks == ["c-1", "c-2"]
    finally:
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        release_first.set()
        for d in daemons:
            d.log.db.close()
        daemons.clear()
        for s in servers:
            s.close()
        servers.clear()

    # Verify durability: c-1 and c-2 are in inbox on disk and not yet in events.
    probe = Log(tmp_path / "log.db")
    assert [data["frame"] for *_, data in probe.queued()] == ["c-1", "c-2"]
    assert probe.events() == []
    probe.db.close()

    # Second run: simulate c-2 redelivered (unacked at crash) + new c-3; replay completes normally.
    acks.remove("c-2")
    frames.append(
        {"id": "c-3", "kind": "message", "user": "U1", "channel": "C1", "ts": "3.0", "link": link3, "text": "three"}
    )
    monkeypatch.setattr(cli, "replay_remembering_sent", real_replay)
    second = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(second_acked.wait(), 5.0)
        await asyncio.wait_for(c3_applied.wait(), 5.0)
        daemon = daemons[0]
        assert daemon.ready
        assert daemon.log.queued() == []
        asks = [(a.source, a.words) for a in daemon.state.of(Ask)]
        assert asks == [(link1, "one"), (link2, "two"), (link3, "three")]
    finally:
        second.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()
        slack_server.close()


@pytest.mark.anyio
async def test_show_change_shortens_prs_and_comments_while_json_and_task_run_stay_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1000.0)
    pr_id = "yasyf/cc-unichat#221"
    long_body = "Summary of the change.\n\n" + ("Detailed rationale paragraph. " * 200)
    long_brief = "First paragraph of brief.\n\n" + ("Detailed task brief context. " * 150)
    long_result = "First paragraph of result.\n\n" + ("Detailed run output lines.\n" * 150)
    review_comment = (
        "Review of head 07095d2: **FIX FIRST**, one small fix in migration hook.\r\n\r\n"
        "## Must fix\r\n\r\n" + ("1. Long finding explanation and reproduction details.\r\n" * 100)
    )
    bot_summary = (
        "<!-- pr-reviewer bot summary -->\n\n"
        "> [!TIP]\n"
        "> **No blocking findings · 1 non-blocking · reviewed 07095d2**\n\n"
        "### Non-blocking\n\n" + ("- Extra nit detail.\n" * 80)
    )
    dry_run = "<!-- release-dry-run -->\n\n### Release footers\n\n**Footers to add:** none\n\n### Details\n\n" + (
        "Dry run table row.\n" * 50
    )
    table_heading = "### Read in this order\n\n| File | Notes |\n|---|---|\n" + ("| `a.py` | x |\n" * 40)
    inline_list = "Fixed findings 1-2.\n- detail A\n- detail B"
    plain_note = "Not needed: already landed on main."
    marker_only = "<!-- hidden marker -->"
    comments = (review_comment, bot_summary, dry_run, table_heading, inline_list, plain_note, marker_only)
    change = Change(
        id=pr_id,
        wait=OWNER,
        repo="yasyf/cc-unichat",
        number=221,
        ask="ask-1",
        lane="lane-a",
        head="07095d2",
        active=900.0,
        title="Refuse unloadable state on startup",
        body=long_body,
        status="open",
        comments=comments,
        lead={"why": "crash on bad snapshot"},
        staging="verified on copy",
        heard=frozenset({"guid-1", "guid-2"}),
    )
    daemon.state = daemon.state.put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="land #221", source="C1/1", lane="lane-a"),
        Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief=long_brief, outcome="ok"),
        Run(id="run-1", wait=None, role="builder", about="task-1", lane="lane-a", outcome="ok", result=long_result),
        change,
    )
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            short_pr = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", pr_id])
            full_pr = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", pr_id, "--json"])
            shown_task = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "task-1"])
            shown_run = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "run-1"])
    finally:
        daemon.log.db.close()

    assert short_pr.exit_code == 0 and full_pr.exit_code == 0
    short_doc, full_doc = json.loads(short_pr.output), json.loads(full_pr.output)
    assert short_doc["prs"] == [
        {
            "url": "https://github.com/yasyf/cc-unichat/pull/221",
            "title": "Refuse unloadable state on startup",
            "state": "OPEN",
        }
    ]
    assert short_doc["comments"] == [
        "Review of head 07095d2: **FIX FIRST**, one small fix in migration hook.",
        "> [!TIP]\n> **No blocking findings · 1 non-blocking · reviewed 07095d2**",
        "### Release footers\n\n**Footers to add:** none",
        "### Read in this order",
        "Fixed findings 1-2.",
        "Not needed: already landed on main.",
        "",
    ]
    assert len(short_pr.output) < len(full_pr.output) / 2
    assert short_doc["heard"] == 2 and sorted(full_doc["heard"]) == ["guid-1", "guid-2"]
    assert full_doc["comments"] == list(comments)
    assert full_doc["prs"][0]["body"] == long_body and full_doc["prs"][0]["comments"] == list(comments)

    assert shown_task.exit_code == 0 and json.loads(shown_task.output)["brief"] == long_brief
    assert shown_run.exit_code == 0 and json.loads(shown_run.output)["result"] == long_result


def fake_install(live: Path) -> Path:
    site = live / "lib/python3.13/site-packages"
    (site / "pkg-1.dist-info").mkdir(parents=True)
    (site / "pkg.py").write_text("WORDS = 'old'\n")
    (site / "pkg-1.dist-info/RECORD").write_text("pkg.py,sha256=a,1\n../../../bin/ccu,sha256=b,1\n")
    (live / "bin").mkdir()
    (live / "bin/ccu").write_bytes(b"#!" + bytes(live) + b"/bin/python\nimport pkg\n")
    (live / "uv-receipt.toml").write_text("[tool]\n")
    return site


def test_a_daemon_runs_from_a_frozen_copy_that_a_reinstall_never_rewrites(tmp_path: Path) -> None:
    site, into = fake_install(live := tmp_path / "tool"), tmp_path / "installs"
    os.utime(live, (0, 0))
    at = cli.freeze(live, into)
    assert at is not None and at.parent == into and not (at / "uv-receipt.toml").exists()
    assert at.stat().st_mtime > time.time() - 60 and (into / "current").read_text() == at.name
    assert cli.freeze(at, into) is None
    (site / "pkg.py").unlink()
    assert (at / "lib/python3.13/site-packages/pkg.py").read_text() == "WORDS = 'old'\n"
    with pytest.raises(click.ClickException, match="still being installed"):
        cli.freeze(live, tmp_path / "half")
    assert list((tmp_path / "half").iterdir()) == []
    (site / "pkg.py").write_text("WORDS = 'new'\n")
    (site / "pkg-1.dist-info/RECORD").write_text("pkg.py,sha256=c,1\n")
    os.utime(at, (0, 0))
    assert (fresh := cli.freeze(live, into)) != at and at.is_dir() and at.stat().st_mtime > time.time() - 60
    stale = into / "1"
    stale.mkdir()
    os.utime(stale, (0, 0))
    assert cli.freeze(live, into) == fresh and sorted(p.name for p in into.iterdir()) == sorted(
        [at.name, fresh.name, "current"]
    )


def test_a_test_or_checkout_daemon_runs_in_place(tmp_path: Path) -> None:
    (tmp_path / "bin").mkdir()
    assert cli.freeze(tmp_path, tmp_path / "installs") is None


def test_cli_check_validates_page_say_and_decide_offline_without_side_effects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setenv("CCU_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("CCU_RUN", "run-999")

    def forbid(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError(f"ccu check must not contact daemon or emit events: {args} {kwargs}")

    monkeypatch.setattr(cli, "rpc", forbid)
    monkeypatch.setattr(cli, "send", forbid)
    runner = CliRunner()

    # Discoverability & author documentation
    assert "check" in runner.invoke(main, ["--help"]).output
    check_help = runner.invoke(main, ["check", "--help"]).output
    assert "page|say|decide DOC" in check_help and "throwaway" in check_help
    assert "ccu check page|say|decide DOC" in cli.usage()
    assert "ccu check page DOC" in runner.invoke(main, ["page", "--help"]).output

    def arch_page(note_len: int = 56, hold_len: int = 60) -> dict[str, Any]:
        return {
            "title": "Service map",
            "blocks": [
                {
                    "kind": "diagram",
                    "arch": {
                        "arch": 1,
                        "name": "svc",
                        "title": "Service layout",
                        "nodes": [
                            {
                                "id": "api",
                                "kind": "service",
                                "name": "API",
                                "role": "handles calls",
                                "nodes": [
                                    {
                                        "id": "db",
                                        "kind": "store",
                                        "name": "DB",
                                        "role": "stores rows",
                                        "medium": "disk",
                                        "holds": [{"text": "rows", "note": "h" * hold_len}],
                                    }
                                ],
                            }
                        ],
                        "notes": [{"on": "api", "text": "n" * note_len}],
                    },
                }
            ],
        }

    # Valid page (at exact nested limits), say post, and decision card (including stdin '-')
    ok_page = runner.invoke(main, ["check", "page", json.dumps(arch_page(56, 60))])
    assert ok_page.exit_code == 0 and json.loads(ok_page.output) == {"ok": True, "kind": "page"}
    ok_stdin = runner.invoke(main, ["check", "page", "-"], input=json.dumps(arch_page(55, 59)))
    assert ok_stdin.exit_code == 0 and json.loads(ok_stdin.output) == {"ok": True, "kind": "page"}

    say_doc = {"title": "s" * 150, "blocks": [{"kind": "text", "text": "All green."}]}
    ok_say = runner.invoke(main, ["check", "say", json.dumps(say_doc)])
    assert ok_say.exit_code == 0 and json.loads(ok_say.output) == {"ok": True, "kind": "say"}

    dec_doc = {
        "title": "d" * 150,
        "blocks": [
            {
                "kind": "options",
                "options": [{"label": "a" * 30}, {"label": "b"}],
                "recommended": "b",
                "reason": "Lower risk",
            }
        ],
    }
    ok_dec = runner.invoke(main, ["check", "decide", json.dumps(dec_doc)])
    assert ok_dec.exit_code == 0 and json.loads(ok_dec.output) == {"ok": True, "kind": "decide"}

    # Normal submission and check paths produce identical field + bound rejections
    bad_cases = [
        (
            "page",
            arch_page(note_len=57),
            "page['blocks'][0]['arch']['notes'][0]['text']: 57 characters exceeds max 56 characters",
        ),
        (
            "page",
            arch_page(hold_len=61),
            "page['blocks'][0]['arch']['nodes'][0]['nodes'][0]['holds'][0]['note']: "
            "61 characters exceeds max 60 characters",
        ),
        (
            "page",
            {"title": "t" * 151, "blocks": [{"kind": "text", "text": "ok"}]},
            "page['title']: 151 characters exceeds max 150 characters",
        ),
        (
            "say",
            {"title": "s" * 151, "blocks": [{"kind": "text", "text": "ok"}]},
            "title: 151 characters exceeds max 150 characters",
        ),
        (
            "say",
            {
                "blocks": [{"kind": "text", "text": "ok"}],
                "thread": {"title": "t" * 151, "blocks": [{"kind": "text", "text": "ok"}]},
            },
            "title: 151 characters exceeds max 150 characters",
        ),
        (
            "say",
            dec_doc,
            "options go through ccu decide, which binds their buttons to a Decision",
        ),
        (
            "decide",
            {"title": "Pick?", "blocks": [{"kind": "text", "text": "no buttons"}]},
            "a decision carries one options block: the buttons the owner taps",
        ),
        (
            "decide",
            {"title": "Pick?", "blocks": [{"kind": "options", "options": [{"label": "a" * 31}, {"label": "b"}]}]},
            "options[0]['label']: 31 characters (1 to 30 characters)",
        ),
    ]
    for kind, doc, expected in bad_cases:
        checked = runner.invoke(main, ["check", kind, json.dumps(doc)])
        submitted = runner.invoke(main, [kind, "ask-1", json.dumps(doc)])
        assert checked.exit_code == 2 and expected in checked.output
        assert submitted.exit_code == 2 and expected in submitted.output

    # Decision missing recommendation reason is rejected offline by `ccu check decide`
    no_reason = {
        "title": "Ship?",
        "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}], "recommended": "Yes"}],
    }
    res = runner.invoke(main, ["check", "decide", json.dumps(no_reason)])
    assert res.exit_code == 2 and "a recommended option needs a reason explaining why" in res.output

    # Malformed JSON is refused cleanly on all three kinds
    for kind in ("page", "say", "decide"):
        bad_json = runner.invoke(main, ["check", kind, "{not-json"])
        assert bad_json.exit_code == 2

    # Nothing written to HOME (no log.db, no ccu.sock, no state)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.anyio
async def test_cli_startup_shallow_budget_merge_keeps_partial_ceilings_fallback_and_main_saved_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = tmp_path / "log.db"
    seed = Log(db)
    old_cfg = {"ceilings": {"2": 3500.0}, "meta": 0.15, "zone": "UTC", "caps": 10}
    seed.append(State(), 100.0, "budget.configured", spend.BUDGET, old_cfg)
    raw_row = json.loads(seed.db.execute("select data from subjects where id = ?", (spend.BUDGET,)).fetchone()[0])
    raw_row.pop("drive", None)
    raw_row.pop("meta_base", None)
    saved_schema = json.loads(seed.db.execute("select value from state where key = 'schema'").fetchone()[0])
    saved_schema["Budget"].pop("drive", None)
    saved_schema["Budget"].pop("meta_base", None)
    with seed.db:
        seed.db.execute("update subjects set data = ? where id = ?", (json.dumps(raw_row), spend.BUDGET))
        seed.db.execute("update state set value = ? where key = 'schema'", (json.dumps(saved_schema),))
    seed.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n\n[budget]\nceilings = { "2" = 3500 }\n')

    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    transport_up = asyncio.Event()
    real_start, real_daemon = asyncio.start_server, cli.Daemon

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def no_tailscale() -> None:
        return None

    async def no_ui(daemon: Daemon) -> None:
        return None

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, now=lambda: 100.0, **kw)
        daemon.watchers.append(lambda _b, _a, ev: transport_up.set() if ev.kind == "transport.up" else None)
        daemons.append(daemon)
        return daemon

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop))
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(cli, "install_ui", no_ui)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", tmp_path / "missing.sock")
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", no_tailscale)
    monkeypatch.setattr(asyncio, "start_server", start_server)

    task = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(transport_up.wait(), 5.0)
        daemon = daemons[0]
        plan = daemon.state[spend.BUDGET]
        assert plan.ceilings == {"2": 3500.0} and plan.drive is None and plan.meta_base is None

        # Incident (rank 0) falls back to 3500 (not profile 5000): $3500 holds and asks to Raise $3,500.
        daemon.submit("owner.said", "C0/1.0", {"text": "incident work", "channel": "C0"})
        ask_inc = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", ask_inc, {"question": "route", "lane": "lane-inc", "channel": "C0", "rank": 0})
        daemon.submit("run.ended", daemon.state["lane-inc"].run, {"outcome": "ok", "dollars": 3500.0})
        daemon.submit("task", ask_inc, {"brief": "incident task"})
        r_inc = next(r for r in daemon.state.live(Run) if r.about == f"task-{daemon.state.seq}")
        assert r_inc.held is not None and r_inc.wait == until(spend.BUDGET)
        raise_inc = next(r for r in daemon.state.live(spend.Raise) if r.key == "0")
        assert raise_inc.amount == 3500.0 and raise_inc.label == "Raise $3,500 today"

        # Priority (rank 1) falls back to 3500 (not profile 3000): $3000 admits, $3500 holds and asks to Raise $3,500.
        daemon.submit("owner.said", "C1/1.0", {"text": "priority work", "channel": "C1"})
        ask_pri = f"ask-{daemon.state.seq}"
        daemon.submit("judge.answered", ask_pri, {"question": "route", "lane": "lane-pri", "channel": "C1", "rank": 1})
        daemon.submit("run.ended", daemon.state["lane-pri"].run, {"outcome": "ok", "dollars": 3000.0})
        daemon.submit("task", ask_pri, {"brief": "priority task 1"})
        r_pri1 = next(r for r in daemon.state.live(Run) if r.about == f"task-{daemon.state.seq}")
        assert r_pri1.held is None and not any(r.key == "1" for r in daemon.state.live(spend.Raise))
        daemon.submit("run.ended", r_pri1.id, {"outcome": "ok", "dollars": 500.0})
        daemon.submit("task", ask_pri, {"brief": "priority task 2"})
        r_pri2 = next(r for r in daemon.state.live(Run) if r.about == f"task-{daemon.state.seq}")
        assert r_pri2.held is not None and r_pri2.wait == until(spend.BUDGET)
        raise_pri = next(r for r in daemon.state.live(spend.Raise) if r.key == "1")
        assert raise_pri.amount == 3500.0 and raise_pri.label == "Raise $3,500 today"

        while pending := [t for t in daemon.running if not t.done()]:
            await asyncio.gather(*pending)
        assert not daemon.state.defects
        reopened = Log(db)
        try:
            assert reopened.replay() == daemon.state
        finally:
            reopened.db.close()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()


@pytest.mark.anyio
async def test_normal_shutdown_flushes_large_reply_and_incomplete_reply_is_explicit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    servers: list[asyncio.Server] = []
    daemons: list[Daemon] = []
    ready, writing, closing, handle_done = asyncio.Event(), asyncio.Event(), asyncio.Event(), asyncio.Event()
    real_start, real_daemon = asyncio.start_server, cli.Daemon

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    async def noop_ui(daemon: Daemon) -> None:
        ready.set()

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)
        real_handle, real_listen = daemon.handle, daemon.listen

        async def watched_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            real_drain, large = writer.drain, False

            async def watched_drain() -> None:
                nonlocal large
                if writer.transport.get_write_buffer_size() > 0:
                    large = True
                    writing.set()
                await real_drain()

            writer.drain = watched_drain  # type: ignore[method-assign]
            try:
                await real_handle(reader, writer)
            finally:
                if large:
                    handle_done.set()

        async def watched_listen(sock: Path) -> asyncio.Server:
            server = await real_listen(sock)
            real_close = server.close

            def watched_close() -> None:
                closing.set()
                real_close()

            server.close = watched_close  # type: ignore[method-assign]
            return server

        daemon.handle = watched_handle  # type: ignore[method-assign]
        daemon.listen = watched_listen  # type: ignore[method-assign]
        daemons.append(daemon)
        return daemon

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {})
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(cli, "install_ui", noop_ui)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", lambda: asyncio.sleep(0, result=None))
    monkeypatch.setattr(asyncio, "start_server", start_server)

    payload = "x" * 2_000_000
    serve_task = asyncio.create_task(cli.serve())
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    follower = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    idle = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        await asyncio.wait_for(ready.wait(), 5.0)
        ruling = daemons[0].submit("ruling", "flush", {"words": payload, "source": "test"})
        daemons[0].state = daemons[0].state.put(
            Run(id="run-op", wait=Wait(deadline=1e12), role="operator", about="t-op", lane="lane-meta", host="local"),
            Task(id="task-job", wait=Wait(deadline=1e12), ask="ask-1", lane="lane-meta", brief="box job", role="job"),
        )
        body = json.dumps({"run": "run-op", "task": "task-job"}).encode()
        follower.connect(str(tmp_path / "ccu.sock"))
        follower.sendall(f"POST /box HTTP/1.1\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)
        with follower.makefile() as fstream:
            while "following task-job" not in await asyncio.wait_for(asyncio.to_thread(fstream.readline), 5.0):
                pass
            assert daemons[0].followers
            idle.connect(str(tmp_path / "ccu.sock"))
            while not daemons[0].reading:
                await asyncio.sleep(0)
            client.connect(str(tmp_path / "ccu.sock"))
            client.sendall(json.dumps({"kind": "show", "subject": f"ruling-{ruling.seq}", "data": {}}).encode() + b"\n")
            await asyncio.wait_for(writing.wait(), 5.0)
            os.kill(os.getpid(), signal.SIGTERM)
            await asyncio.wait_for(closing.wait(), 5.0)
            assert not serve_task.done() and not handle_done.is_set()
            with pytest.raises(OSError), socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.connect(str(tmp_path / "ccu.sock"))
            assert await asyncio.wait_for(asyncio.to_thread(fstream.read), 2.0) == ""
            assert await asyncio.wait_for(asyncio.to_thread(idle.recv, 16), 2.0) == b""
            assert daemons[0].state["task-job"].open
            with client.makefile() as stream:
                raw = await asyncio.to_thread(stream.readline)
            await asyncio.wait_for(serve_task, 2.0)
            assert handle_done.is_set() and raw.endswith("\n") and json.loads(raw)["words"] == payload
    finally:
        for sock in (client, follower, idle):
            sock.close()
        if not serve_task.done():
            serve_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await serve_task
        for daemon in daemons:
            pending = list(daemon.running)
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()
        for server in servers:
            server.close()

    monkeypatch.setattr(daemon_mod, "SHUTDOWN_WAIT", 0.1)
    stalled_daemon = Daemon(Log(tmp_path / "stall.db"), {})
    stalled_writing = asyncio.Event()
    real_stalled_handle = stalled_daemon.handle

    async def watched_stalled(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        real_drain = writer.drain

        async def stalled_drain() -> None:
            if writer.transport.get_write_buffer_size() > 0:
                stalled_writing.set()
            await real_drain()

        writer.drain = stalled_drain  # type: ignore[method-assign]
        await real_stalled_handle(reader, writer)

    stalled_daemon.handle = watched_stalled  # type: ignore[method-assign]
    stalled = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stalled_ruling = stalled_daemon.submit("ruling", "stall", {"words": payload, "source": "test"})
        stalled_server = await stalled_daemon.listen(tmp_path / "stall.sock")
        stalled.connect(str(tmp_path / "stall.sock"))
        req = json.dumps({"kind": "show", "subject": f"ruling-{stalled_ruling.seq}", "data": {}}).encode() + b"\n"
        stalled.sendall(req)
        await asyncio.wait_for(stalled_writing.wait(), 5.0)
        await asyncio.wait_for(stalled_daemon.shutdown(stalled_server), 1.0)
        await asyncio.wait_for(stalled_server.wait_closed(), 1.0)
    finally:
        stalled.close()
        if stalled_daemon.timer:
            stalled_daemon.timer.cancel()
        stalled_daemon.log.db.close()

    async def truncated(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readline()
        writer.write(b'{"seq": 330772, "items": [{"id": "a')
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_unix_server(truncated, tmp_path / "ccu.sock"):
        result = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"])
    assert result.exit_code == 1
    assert "incomplete daemon reply" in result.output and "mutation may have applied" in result.output
    assert "never replay" in result.output


@pytest.mark.anyio
async def test_synthetic_restart_preserves_multiple_active_http_box_followers_while_draining(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)
    (tmp_path / "config.toml").write_text('owner = "U1"\n[budget]\njob_caps = 5\n')
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe_sock:
        probe_sock.bind(("127.0.0.1", 0))
        http_port = probe_sock.getsockname()[1]

    daemons: list[Daemon] = []
    ready_events: list[asyncio.Event] = []
    writing, closing = asyncio.Event(), asyncio.Event()
    local_ports: list[int] = []
    real_start, real_daemon = asyncio.start_server, cli.Daemon

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        if host == "100.64.0.1":
            return await real_start(callback, "127.0.0.1", http_port, **kw)
        server = await real_start(callback, host, 0, **kw)
        if port == web.PORT:
            local_ports.append(server.sockets[0].getsockname()[1])
        return server

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    async def hold_effect(id: str, effect: Effect, state: State) -> Outcome | None:
        await asyncio.Event().wait()
        return None

    async def noop_ui(daemon: Daemon) -> None:
        ready_events[-1].set()

    def make_daemon(*args: Any, **kw: Any) -> Daemon:
        daemon = real_daemon(*args, **kw)
        real_handle, real_listen = daemon.handle, daemon.listen

        async def watched_handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            real_drain = writer.drain

            async def watched_drain() -> None:
                if writer.transport.get_write_buffer_size() > 0:
                    writing.set()
                await real_drain()

            writer.drain = watched_drain  # type: ignore[method-assign]
            await real_handle(reader, writer)

        async def watched_listen(sock: Path) -> asyncio.Server:
            server = await real_listen(sock)
            real_close = server.close

            def watched_close() -> None:
                closing.set()
                real_close()

            server.close = watched_close  # type: ignore[method-assign]
            return server

        daemon.handle = watched_handle  # type: ignore[method-assign]
        daemon.listen = watched_listen  # type: ignore[method-assign]
        daemons.append(daemon)
        return daemon

    async def fake_tailscale() -> dict[str, Any]:
        return {"name": "mac.tail.ts.net", "addresses": ["100.64.0.1"], "login": "u@x", "https": False}

    async def fake_whois(*args: str) -> str:
        return json.dumps({"Node": {"Name": "w-rem.tail.ts.net"}})

    monkeypatch.setattr(cli, "HOME", tmp_path)
    execs = {"run.start": hold_effect, "run.follow": hold_effect, "run.check": hold_effect, "run.release": hold_effect}
    monkeypatch.setattr(cli, "EXECUTORS", execs)
    monkeypatch.setattr(cli, "Daemon", make_daemon)
    monkeypatch.setattr(cli, "install_ui", noop_ui)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", fake_tailscale)
    monkeypatch.setattr(web, "run", fake_whois)
    monkeypatch.setattr(asyncio, "start_server", start_server)

    ready_events.append(asyncio.Event())
    serve1 = asyncio.create_task(cli.serve())
    serve2: asyncio.Task[None] | None = None
    procs: list[tuple[int, str, str, Path, subprocess.Popen[str]]] = []
    unix_client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    http_idle = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sse_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        await asyncio.wait_for(ready_events[0].wait(), 5.0)
        d1 = daemons[0]
        payload = "z" * 2_000_000
        ruling = d1.submit("ruling", "http-drain", {"words": payload, "source": "test"})
        d1.submit("lane.configured", "lane-a", {"model": "opus"})
        ask_id = f"ask-{d1.submit('lane.asked', 'lane-a', {'text': 'followers'}).seq}"
        rem_seq = d1.submit("task", ask_id, {"brief": "remote caller", "role": "builder"}).seq
        d1.submit("run.started", f"run-{rem_seq}", {"host": "bx_rem", "workspace": "w-rem", "stream": "", "pid": 1})

        env = {**os.environ, "CCU_URL": f"http://127.0.0.1:{http_port}", "PYTHONUNBUFFERED": "1"}
        for code in (0, 2, 3):
            spool = tmp_path / f"job-{code}.jsonl"
            spool.write_text(json.dumps({"type": "job.out", "text": f"pre-{code}"}) + "\n")
            needs = {"command": f"exit {code}", "host": "box"}
            j_seq = d1.submit("task", ask_id, {"brief": f"job {code}", "role": "job", "needs": needs}).seq
            task_id, run_id = f"task-{j_seq}", f"run-{j_seq}"
            d1.submit("run.started", run_id, {"host": f"bx_{code}", "stream": str(spool), "pid": 10 + code})
            proc = subprocess.Popen(
                [sys.executable, "-m", "cc_unichat", "box", "--follow", task_id],
                cwd=tmp_path,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            procs.append((code, task_id, run_id, spool, proc))

        for code, _, _, _, proc in procs:
            assert proc.stdout is not None
            first_line = await asyncio.wait_for(asyncio.to_thread(proc.stdout.readline), 5.0)
            assert first_line == f"pre-{code}\n"
        assert len(d1.followers) == 3

        http_idle.connect(("127.0.0.1", http_port))
        while not d1.reading:
            await asyncio.sleep(0)
        sse_sock.connect(("127.0.0.1", local_ports[-1]))
        sse_sock.sendall(b"GET /stream HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        assert await asyncio.wait_for(asyncio.to_thread(sse_sock.recv, 64), 5.0)
        unix_client.connect(str(tmp_path / "ccu.sock"))
        req = json.dumps({"kind": "show", "subject": f"ruling-{ruling.seq}", "data": {}}).encode() + b"\n"
        unix_client.sendall(req)
        await asyncio.wait_for(writing.wait(), 5.0)

        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(closing.wait(), 5.0)
        assert not serve1.done()
        with pytest.raises(OSError), socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.connect(("127.0.0.1", http_port))
        assert await asyncio.wait_for(asyncio.to_thread(http_idle.recv, 16), 2.0) == b""
        # Keep daemon 1 draining briefly while all 3 followers hit the closed port and back off.
        await asyncio.sleep(0.15)
        assert all(proc.poll() is None for *_, proc in procs)

        with unix_client.makefile() as stream:
            raw = await asyncio.to_thread(stream.readline)
        await asyncio.wait_for(serve1, 2.0)
        assert raw.endswith("\n") and json.loads(raw)["words"] == payload

        ready_events.append(asyncio.Event())
        serve2 = asyncio.create_task(cli.serve())
        await asyncio.wait_for(ready_events[1].wait(), 5.0)
        d2 = daemons[1]
        deadline = time.monotonic() + 10.0
        while len(d2.followers) < 3 and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        assert len(d2.followers) == 3

        for code, _, run_id, spool, _ in procs:
            with spool.open("a") as out:
                out.write(json.dumps({"type": "job.out", "text": f"post-{code}"}) + "\n")
                out.write(json.dumps({"type": "result", "exit": code}) + "\n")
            d2.submit("run.ended", run_id, {"outcome": "ok" if code == 0 else "failed"})

        for code, _, _, _, proc in procs:
            rest, err = await asyncio.wait_for(asyncio.to_thread(proc.communicate), 5.0)
            assert proc.returncode == code, err
            assert rest == f"post-{code}\n"
    finally:
        for sock in (unix_client, http_idle, sse_sock):
            sock.close()
        for *_, proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)
        for task in (serve1, serve2):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        for daemon in daemons:
            for running_task in list(daemon.running):
                running_task.cancel()
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()


@pytest.mark.anyio
async def test_sigterm_bounds_process_exit_when_visual_request_cancels_hanging_chrome(tmp_path: Path) -> None:
    home = tmp_path / "state" / "cc-unichat"
    (home / "ui" / "node_modules" / "cc-ui").mkdir(parents=True)
    (home / "ui" / "node_modules" / "cc-ui" / "package.json").write_text("{}")
    (home / "config.toml").write_text('owner = "U1"\n')
    pid_file = tmp_path / "chrome.pid"
    fake_chrome = tmp_path / "fake-chrome"
    fake_chrome.write_text(
        f"#!{sys.executable}\n"
        "import os, time\n"
        f"with open({str(pid_file) + '.tmp'!r}, 'w') as out: out.write(str(os.getpid()))\n"
        f"os.replace({str(pid_file) + '.tmp'!r}, {str(pid_file)!r})\n"
        "os.read(3, 65536)\n"
        "time.sleep(60)\n"
    )
    fake_chrome.chmod(0o755)
    launcher = tmp_path / "run_daemon.py"
    launcher.write_text(
        textwrap.dedent(
            """\
            import asyncio
            from cc_unichat import changes, cli, daemon, intake, web

            real_start = asyncio.start_server
            async def start_ephemeral(cb, host, port, **kw):
                return await real_start(cb, host, 0, **kw)
            async def subscribed(id, effect, state):
                return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}
            async def noop_ui(d):
                return None

            daemon.SHUTDOWN_WAIT = 0.4
            cli.EXECUTORS = {}
            cli.install_ui = noop_ui
            changes.REPOS = {}
            intake.subscriber = lambda *_: subscribed
            web.tailscale = lambda: asyncio.sleep(0, result=None)
            asyncio.start_server = start_ephemeral
            asyncio.run(cli.serve())
            """
        )
    )
    env = {**os.environ, "XDG_STATE_HOME": str(tmp_path / "state"), "CHROME": str(fake_chrome)}
    proc = subprocess.Popen([sys.executable, str(launcher)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    sock = home / "ccu.sock"
    vis_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    chrome_pid: int | None = None
    try:
        for _ in range(200):
            if proc.poll() is not None:
                out, err = proc.communicate(timeout=2)
                raise AssertionError(f"daemon exited early ({proc.returncode}): {out!r} {err!r}")
            try:
                r, w = await asyncio.open_unix_connection(str(sock))
                w.write(json.dumps({"kind": "show", "subject": "", "data": {}}).encode() + b"\n")
                await w.drain()
                reply = json.loads(await r.readline())
                w.close()
                await w.wait_closed()
                if "refused" not in reply:
                    break
            except OSError:
                pass
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("daemon never became ready")

        for kind, subject, data in (
            ("lane.configured", "lane-a", {"model": "opus"}),
            ("lane.asked", "lane-a", {"text": "vis"}),
        ):
            r, w = await asyncio.open_unix_connection(str(sock))
            w.write(json.dumps({"kind": kind, "subject": subject, "data": data}).encode() + b"\n")
            await w.drain()
            reply = json.loads(await r.readline())
            w.close()
            await w.wait_closed()
        ask_id = reply["id"]

        doc = {"title": "chart", "blocks": [{"kind": "visual", "visual": "chart", "source": "{}", "caption": "chart"}]}
        vis_req = json.dumps({"kind": "say", "subject": ask_id, "data": {"doc": doc}}).encode() + b"\n"
        vis_sock.connect(str(sock))
        vis_sock.sendall(vis_req)

        for _ in range(200):
            if pid_file.is_file() and pid_file.read_text().strip().isdigit():
                chrome_pid = int(pid_file.read_text().strip())
                break
            await asyncio.sleep(0.02)
        assert chrome_pid is not None

        t0 = time.monotonic()
        proc.terminate()
        rc = await asyncio.to_thread(proc.wait, 3.0)
        elapsed = time.monotonic() - t0
        assert rc == 0 and elapsed < 3.0
        with pytest.raises(ProcessLookupError):
            os.kill(chrome_pid, 0)
    finally:
        vis_sock.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2)
        if chrome_pid is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(chrome_pid, signal.SIGKILL)
