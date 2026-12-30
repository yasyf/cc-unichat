from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
import zlib
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import click
import httpx
import pytest
from click.testing import CliRunner

from ccu import ro
from cc_unichat import changes, cli, config, drive, effects, intake, pages, run, spend, web
from cc_unichat.changes import Approval, Change
from cc_unichat.cli import main
from cc_unichat.daemon import NAMELESS, STARTING, Daemon, Drives
from cc_unichat.effects import Outcome
from cc_unichat.log import DriveLog, Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Lane, Post, Run, State, Subject, Task, Wait, until
from tests.test_reduce import Story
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
        "self-filling live list blocks are refused",
    ):
        assert token in page_line
    glance = {"tone": "plain", "status": "Checking", "next": "Rank"}
    page = {"title": "Map", "glance": glance, "blocks": [{"kind": "tasks", "tasks": [{"title": "Rank", "state": "todo"}]}]}
    pages.check(page)
    pages.check(page | {"glance": glance | {"tone": "info"}})
    live_scope = page | {"blocks": [{"kind": "tasks", "scope": "ask:ask-8800"}]}
    for bad in (page | {"glance": glance | {"tone": "urgent"}}, live_scope):
        with pytest.raises(ValueError):
            pages.check(bad)
    with pytest.raises(ValueError, match="write static items or a link to the drive list instead"):
        pages.check(live_scope)


def test_cli_decide_correct_sends_field_correction_and_drops_replace(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: sent.append((kind, subject, data)) or {"seq": 9})
    doc = {"title": "Which?", "blocks": [{"kind": "options", "options": [{"label": "a"}, {"label": "b"}]}]}
    args = ["decide", "ask-1", json.dumps("Fixed."), "--correct", "dec-3", "--field", "/blocks/1/text"]
    result = CliRunner().invoke(main, args)
    assert result.exit_code == 0 and json.loads(result.output) == {"seq": 9, "decision": "dec-3"}
    assert sent == [("decide", "ask-1", {"correct": "dec-3", "field": "/blocks/1/text", "value": "Fixed."})]
    assert CliRunner().invoke(main, ["decide", "ask-1", json.dumps(doc), "--replace", "dec-3"]).exit_code == 2
    assert CliRunner().invoke(main, ["decide", "ask-1", json.dumps("x"), "--correct", "dec-3"]).exit_code == 2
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
        ("task.answered", "task-7", {"text": "Keep legacy"}),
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

    def fake_rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        events.append(("rpc", (kind, subject, data)))
        return {"id": subject, "mail": "ccu-ask-1", "operator": "operator"} if kind == "show" else {"seq": 9}

    monkeypatch.setattr(cli, "rpc", fake_rpc)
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
        ("rpc", ("show", "lane-a", {})),
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu-ask-1",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu-ask-1",
                    "Check PR #12",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    explicit = runner.invoke(main, ["steer", "lane-a@ccu-ask-2", "Use DAG dispatch", "--ledger", "Operator: use DAG"])
    assert explicit.exit_code == 0 and explicit.output == ""
    assert events == [
        ("rpc", ("lane.configured", "lane-a", {"ledger": "Operator: use DAG"})),
        (
            "cci",
            (
                [
                    "cci",
                    "post",
                    "--drive",
                    "ccu-ask-2",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu-ask-2",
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
        ("rpc", ("show", "lane-a", {})),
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
                    "ccu-ask-1",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu-ask-1",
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
        ("rpc", ("show", "lane-a", {})),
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
                    "ccu-ask-1",
                    "--lane",
                    "operator",
                    "--kind",
                    "note",
                    "--to",
                    "lane-a@ccu-ask-1",
                    "Switch to DAG",
                ],
                True,
            ),
        ),
    ]

    events.clear()
    fresh_only = runner.invoke(main, ["steer", "lane-a", "Reset", "--fresh", "--ledger", "Operator: fresh"])
    assert fresh_only.exit_code == 0 and fresh_only.output == ""
    assert events[1] == ("rpc", ("lane.configured", "lane-a", {"fresh": True, "ledger": "Operator: fresh"}))
    assert events[2][0] == "cci" and events[2][1][0][-1] == "Reset"

    events.clear()
    cleared_brief = runner.invoke(main, ["steer", "lane-a", "Clear", "--brief", ""])
    assert cleared_brief.exit_code == 0 and cleared_brief.output == ""
    assert events[1] == ("rpc", ("lane.configured", "lane-a", {"brief": "", "fresh": True}))
    assert events[2][0] == "cci" and events[2][1][0][-1] == "Clear"

    events.clear()
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: {"id": subject})
    no_drive = runner.invoke(main, ["steer", "lane-orphan", "Hello"])
    assert no_drive.exit_code == 1 and "works in no drive" in no_drive.output and events == []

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


@pytest.mark.anyio
async def test_cli_steer_from_other_cci_drive_delivers_once_as_operator_without_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from cc_unichat import cci
    from cc_unichat.daemon import mail as mail_line

    cci_envs = (
        "CLAUDE_LONG_RUNNING_DRIVE",
        "CCI_SESSION_ID",
        "PI_SESSION_ID",
        "GROK_SESSION_ID",
        "CLAUDE_CODE_SESSION_ID",
        "CODEX_THREAD_ID",
        "CURSOR_CONVERSATION_ID",
        "CURSOR_AGENT_SOCKET",
        "CCI_DRIVE",
    )
    calls: list[tuple[list[str], dict[str, str] | None]] = []
    force_fail, session_bound_drive = [False], ["other-drive"]

    def fake_run(argv: list[str], check: bool = False, env: dict[str, str] | None = None) -> None:
        calls.append((list(argv), env))
        assert env is None, "ccu steer must preserve session environment"
        drv = argv[argv.index("--drive") + 1] if "--drive" in argv else ""
        has_sess = any(os.environ.get(k) for k in cci_envs[1:-1])
        env_drv = (os.environ.get("CLAUDE_LONG_RUNNING_DRIVE") or "").strip()
        if force_fail[0] or (drv and ((has_sess and session_bound_drive[0] != drv) or (env_drv and env_drv != drv))):
            raise subprocess.CalledProcessError(1, argv)

    for k in cci_envs:
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(cli, "rpc", lambda kind, subject, **data: {"id": subject, "mail": "ccu-ask-1", "operator": "operator"})
    monkeypatch.setattr(cli, "subprocess", type("Sub", (), {"run": staticmethod(fake_run)}))
    runner = CliRunner()

    # Unbound (and invented CCI_DRIVE alone) keeps --drive box behavior.
    monkeypatch.setenv("CCI_DRIVE", "other-drive")
    assert runner.invoke(main, ["steer", "lane-a", "Unbound steer"]).exit_code == 0
    monkeypatch.delenv("CCI_DRIVE", raising=False)
    monkeypatch.setenv("CLAUDE_LONG_RUNNING_DRIVE", "ccu-ask-1")
    assert runner.invoke(main, ["steer", "lane-a", "Same drive"]).exit_code == 0
    assert calls == [
        (["cci", "post", "--drive", "ccu-ask-1", "--lane", "operator", "--kind", "note", "--to", "lane-a@ccu-ask-1", "Unbound steer"], None),
        (["cci", "post", "--drive", "ccu-ask-1", "--lane", "operator", "--kind", "note", "--to", "lane-a@ccu-ask-1", "Same drive"], None),
    ]
    unbound_argv = calls[0][0]

    # Bound via real CLAUDE_LONG_RUNNING_DRIVE to another drive: omits --drive, preserves env, uses --to lane@target.
    calls.clear()
    monkeypatch.setenv("CLAUDE_LONG_RUNNING_DRIVE", "other-drive")
    assert runner.invoke(main, ["steer", "lane-a", "Focus on pause fix"]).exit_code == 0
    assert runner.invoke(main, ["steer", "lane-a@ccu-ask-2", "Explicit target"]).exit_code == 0
    assert calls == [
        (["cci", "post", "--lane", "operator", "--kind", "note", "--to", "lane-a@ccu-ask-1", "Focus on pause fix"], None),
        (["cci", "post", "--lane", "operator", "--kind", "note", "--to", "lane-a@ccu-ask-2", "Explicit target"], None),
    ]

    # Real cci session env vars (Claude/Codex/Cursor/Pi/Grok/CCI): omit --drive and preserve session identity; never retry.
    monkeypatch.delenv("CLAUDE_LONG_RUNNING_DRIVE", raising=False)
    for var in ("CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "CCI_SESSION_ID", "PI_SESSION_ID", "CURSOR_CONVERSATION_ID"):
        calls.clear()
        monkeypatch.setenv(var, f"sess-{var}")
        assert runner.invoke(main, ["steer", "lane-a", f"Via {var}"]).exit_code == 0
        assert calls == [
            (["cci", "post", "--lane", "operator", "--kind", "note", "--to", "lane-a@ccu-ask-1", f"Via {var}"], None)
        ]
        monkeypatch.delenv(var, raising=False)
    cross_argv = calls[0][0]

    calls.clear()
    force_fail[0] = True
    assert runner.invoke(main, ["steer", "lane-a", "Bus down"]).exit_code != 0
    assert len(calls) == 1

    # Supported addressing delivery: target-drive post arrives once as bare operator; shared-ccu cross-drive post stays qualified.
    async def noop(*_: Any) -> None:
        return None

    store = DriveLog(tmp_path / "steer-mail.db")
    drives: Drives | None = None
    try:
        for dr, lane, ask, mail in (
            ("drive-a", "lane-a", "ask-1", "ccu-ask-1"),
            ("drive-b", "lane-b", "ask-2", "ccu-ask-2"),
        ):
            seed = State().put(
                Lane(id=lane, wait=OWNER, channel=f"C-{dr}"),
                Ask(id=ask, wait=OWNER, words=dr, source=f"C-{dr}/1.0", lane=lane, mail=mail, operator="operator"),
            )
            with store.db:
                store.persist(dr, State(), seed, {}, full=True)
        drives = Drives(store, dict.fromkeys(effects.EXECUTORS, noop), now=lambda: 100.0)
        dm_a, dm_b = drives.daemons["drive-a"], drives.daemons["drive-b"]
        dm_a.ready = dm_b.ready = True
        rec_own = {
            "drive": unbound_argv[unbound_argv.index("--drive") + 1],
            "seq": 10,
            "kind": unbound_argv[unbound_argv.index("--kind") + 1],
            "lane": unbound_argv[unbound_argv.index("--lane") + 1],
            "to": [unbound_argv[unbound_argv.index("--to") + 1]],
            "text": unbound_argv[-1],
        }
        cci.take(dm_a, rec_own, drives)
        evs_a = [e for e in dm_a.log.events() if e.kind == "cci.record"]
        assert len(evs_a) == 1 and evs_a[0].subject == "cci:ccu-ask-1" and evs_a[0].data["lane"] == "operator"
        assert mail_line(evs_a[0]) == {"kind": "cci.record", "text": "operator (note): Unbound steer"}
        assert dm_a.state["lane-a"].run is not None
        assert len(list(dm_a.state.of(Ask))) == 1 and not list(dm_a.state.of(Post))

        rec_shared = {
            "drive": "ccu",
            "seq": 11,
            "kind": cross_argv[cross_argv.index("--kind") + 1],
            "lane": cross_argv[cross_argv.index("--lane") + 1],
            "to": [cross_argv[cross_argv.index("--to") + 1]],
            "text": cross_argv[-1],
        }
        cci.take(dm_a, rec_shared, drives)
        evs_a = [e for e in dm_a.log.events() if e.kind == "cci.record" and e.subject == "cci:ccu-ask-1"]
        assert len(evs_a) == 2 and evs_a[1].data["lane"] == "operator@ccu"
        assert mail_line(evs_a[1]) == {"kind": "cci.record", "text": f"operator@ccu (note): {cross_argv[-1]}"}
        assert not [e for e in dm_b.log.events() if e.kind == "cci.record"] and dm_b.state["lane-b"].run is None
    finally:
        if drives is not None:
            await drives.close()
        store.db.close()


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
    store = DriveLog(tmp_path / "log.db")
    events, state, now = store.of("ask-2"), State(), time.time()
    for kind, subject, data in (
        ("budget.configured", spend.BUDGET, spend.DEFAULT | {"scoped": True}),
        ("owner.said", "C1/1.0", {"text": "build it", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        ("task", "ask-2", {"brief": "ship it"}),
    ):
        state, _ = events.append(state, now, kind, subject, data)
    run_id = next(r.id for r in state.live(Run) if r.about == "task-4")
    store.db.execute("delete from outbox where kind != 'run.start' or json_extract(data, '$.run') != ?", (run_id,))
    store.db.close()

    (tmp_path / "config.toml").write_text(f'owner = "U1"\n[remote]\ncommand = ["cc-remote"]\nccu = "{run.CCU}"\n')

    seen: list[list[str]] = []
    launched = asyncio.Event()
    servers: list[asyncio.Server] = []
    hosts_list: list[Drives] = []
    real_start, real_drives = asyncio.start_server, cli.Drives

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def slow_tailscale() -> dict[str, Any]:
        await asyncio.sleep(0.05)
        return {"name": "box.ts.net", "addresses": [], "login": "me", "https": False}

    async def fake_output(*argv: str, stdin: str | bytes | None = None) -> bytes:
        if argv[1:3] == ("pool", "claim"):
            return json.dumps({"workspace": "w-1", "machine": "m-1"}).encode()
        if argv[1:3] == ("step", "--detach"):
            if f"CCU_RUN={run_id}" in argv:
                seen.append(list(argv))
                launched.set()
            return json.dumps({"pid": "12345"}).encode()
        return b""

    def fake_detach(
        argv: list[str], stream: Path, body: bytes, gate: Path, env: Any, trees: Any, record: Any = None
    ) -> int:
        if f"CCU_RUN={run_id}" in argv:
            seen.append(argv)
            launched.set()
        return 12345

    async def subscribed(id: str, effect: Effect, state: State) -> tuple[str, str, dict[str, Any]]:
        return "transport.up", intake.TRANSPORT, {"attempt": effect.data["attempt"]}

    def make_drives(*args: Any, **kw: Any) -> Drives:
        drives = real_drives(*args, **kw)
        hosts_list.append(drives)
        return drives

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {"run.start": run.start})
    monkeypatch.setattr(cli, "Drives", make_drives)
    monkeypatch.setattr(cli, "install_ui", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(effects, "URL", None)
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", slow_tailscale)
    monkeypatch.setattr(run, "output", fake_output)
    monkeypatch.setattr(run, "keyed", lambda *_, **__: asyncio.sleep(0))
    monkeypatch.setattr(run, "detach", fake_detach)
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    task = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(launched.wait(), 5.0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for drives in hosts_list:
            pending = [*(t for dm in drives.daemons.values() for t in dm.running), *drives.tasks]
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
            drives.store.db.close()
        for server in servers:
            server.close()

    assert {f"CCU_RUN={run_id}", "CCU_DRIVE=ask-2", f"CCU_URL=http://box:{web.PORT}/"} <= set(seen[0])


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
        result = await asyncio.to_thread(CliRunner().invoke, cli.main, ["problem", "boom"])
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
async def test_cli_show_prints_attention_all_prints_every_row_and_json_returns_raw_hosts(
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
    daemon.log.persist(State(), daemon.state, {}, full=True)
    monkeypatch.setattr(ro, "now_fn", lambda: 1000.0)
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            bare = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"])
            full = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "--all"])
            raw = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "--json"])
            one = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "dec-6"])
            listed = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show", "--list"])
    finally:
        daemon.log.db.close()

    assert bare.exit_code == 0 and bare.output == (
        "Waiting on you (2):\n  dec-6  decision  lane-a  Pick runner\n"
        "  yasyf/cc-unichat#42  pr  lane-a  Fix show output\n"
        "Holds (1):\n  1 run held for spend\nBlocked: none\nFaults: none\n"
        "Quiet: 1 running, 1 ready to start, 0 waiting on other work, 2 open lanes; `ccu show --all` lists every row.\n"
    )
    assert full.exit_code == 0 and not full.output.lstrip().startswith("{")
    for absent in ("run-1", "run-2", "dec-7", "Old choice", "lane-idle"):
        assert absent not in full.output
    assert "Lanes (1):\n  lane-a  waiting:" in full.output
    assert "Running (1):\n  run-3  builder  lane-a  5m  sprite-7 (pool-7)" in full.output
    assert "Queued (2):" in full.output
    assert "  task-4  implement  lane-a  Add live summary" in full.output
    assert "  run-5  research  lane-a  held (spend, task-5)" in full.output
    assert "Open cards (2):" in full.output
    assert "  dec-6  decision  lane-a  Pick runner" in full.output
    assert "  yasyf/cc-unichat#42  pr  lane-a  Fix show output" in full.output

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
    daemon.log.persist(State(), daemon.state, {}, full=True)
    monkeypatch.setattr(ro, "now_fn", lambda: 0.0)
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
async def test_cli_log_prints_the_rows_a_subject_kind_and_range_pick_oldest_first(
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
            ranged = await logged("--after", str(every[1]["seq"]), "--before", str(every[4]["seq"]))
            none = await logged("--kind", "owner.said")
    finally:
        daemon.log.db.close()

    assert [e["data"]["error"] for e in every] == [f"TimeoutError({n})" for n in range(1, 6)]
    assert [e["data"]["error"] for e in about] == ["TimeoutError(3)", "TimeoutError(5)"]
    assert [e["data"]["error"] for e in ranged] == ["TimeoutError(3)", "TimeoutError(4)"]
    assert none == []


@pytest.mark.anyio
async def test_reads_print_what_the_program_prints_without_loading_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "cc-unichat"
    home.mkdir()
    monkeypatch.setattr(cli, "HOME", home)
    for name in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE"):
        monkeypatch.delenv(name, raising=False)

    async def started(id: str, effect: Effect, state: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "sim"}

    daemon = Daemon(Log(home / "log.db"), {"run.start": started})
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT)
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "review PR"})
    for n in range(1, 4):
        daemon.submit("reacted", f"run-{n % 2}", {"error": f"TimeoutError({n})"})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)
    owner = next(r.id for r in daemon.state.live(Run) if r.lane == "lane-a" and r.role == "owner")
    only = "import sys, ccu; ccu.main(); sys.exit(any(m.startswith('cc_unichat') for m in sys.modules))"
    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {"XDG_STATE_HOME": str(tmp_path)}
    reads = [["show"], ["show", "--all"], ["show", "--list"], ["show", "lane-a", "--json"], ["spend"], ["spend", "--json"], ["inbox"]]
    reads += [["log", "--kind", "reacted", "--limit", "2"], ["log", "run-1", "--text", "TimeoutError(3)"]]
    try:
        async with await daemon.listen(home / "ccu.sock"):
            await asyncio.to_thread(CliRunner().invoke, cli.main, ["inbox"], env={"CCU_RUN": owner})
            for argv in reads:
                thin = await asyncio.to_thread(
                    subprocess.run,
                    [sys.executable, "-c", only, *argv],
                    env=env | {"CCU_RUN": owner},
                    capture_output=True,
                    text=True,
                )
                full = await asyncio.to_thread(CliRunner().invoke, cli.main, argv, env={"CCU_RUN": owner})
                assert (thin.returncode, thin.stdout) == (full.exit_code, full.stdout), (argv, thin.stderr)
    finally:
        for running_task in (pending := list(daemon.running)):
            running_task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()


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
    store = DriveLog(tmp_path / "log.db")
    store.append("ask-1", State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    store.db.close()
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    site = tmp_path / "site"
    site.mkdir()
    (site / "package.json").write_text(json.dumps({"dependencies": {"cc-ui": "github:yasyf/cc-ui#v0.4.0"}}))
    (site / "bun.lock").write_text("")

    servers: list[asyncio.Server] = []
    hosts_list: list[Drives] = []
    defect_seen = asyncio.Event()
    real_start, real_drives = asyncio.start_server, cli.Drives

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

    def make_drives(*args: Any, **kw: Any) -> Drives:
        drives = real_drives(*args, **kw)

        def watch(_dr: str, before: State, after: State, event: Any) -> None:
            if "effect.failed:ui.install" in after.defects:
                defect_seen.set()

        drives.watchers.append(watch)
        hosts_list.append(drives)
        return drives

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", {"judge": fake_judge})
    monkeypatch.setattr(cli, "Drives", make_drives)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "subscriber", lambda *_: subscribed)
    monkeypatch.setattr(web, "tailscale", no_tailscale)
    monkeypatch.setattr(pages, "SITE", site)
    monkeypatch.setattr(pages, "MODULES", tmp_path / "ui/node_modules")
    monkeypatch.setattr(pages, "_run_bun", missing_bun)
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    task = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(defect_seen.wait(), 5.0)
        dm = hosts_list[0].daemons["ask-1"]
        assert dm.state.defects["effect.failed:ui.install"] == 1
        failed = [e.data["error"] for e in dm.log.events() if e.subject == "ui.install"]
        assert failed == ["FileNotFoundError('bun')"]
        port = servers[0].sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        await writer.drain()
        raw = await reader.read()
        writer.close()
        assert raw.startswith(b"HTTP/1.1 200 OK")
        shown = await asyncio.to_thread(CliRunner().invoke, cli.main, ["show"], env={"CCU_DRIVE": "ask-1"})
        assert shown.exit_code == 0
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for drives in hosts_list:
            pending = [*(t for dm in drives.daemons.values() for t in dm.running), *drives.tasks]
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
            drives.store.db.close()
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
    store = DriveLog(tmp_path / "log.db")
    sa, _ = store.append("ask-a", State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    store.append("ask-a", sa, 1.1, "transport.start", intake.TRANSPORT, {})
    sb, _ = store.append("ask-b", State(), 1.2, "lane.configured", "lane-b", {"channel": "C2"})
    store.append("ask-b", sb, 1.3, "transport.start", intake.TRANSPORT, {})
    store.db.close()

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

    real_start, real_drives = asyncio.start_server, cli.Drives
    servers: list[asyncio.Server] = []
    hosts_list: list[Drives] = []
    f4_applied = asyncio.Event()

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    def make_drives(*args: Any, **kw: Any) -> Drives:
        drives = real_drives(*args, **kw)
        drives.daemons["ask-a"].ready = False
        drives.watchers.append(lambda dr, _b, _a, ev: f4_applied.set() if dr == "ask-a" and ev.data.get("frame") == "f-4" else None)
        hosts_list.append(drives)
        return drives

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
    monkeypatch.setattr(cli, "Drives", make_drives)
    monkeypatch.setattr(cli, "install_ui", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", sock_path)
    monkeypatch.setattr(web, "tailscale", lambda: asyncio.sleep(0, result=None))
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    async def call_sock(request: dict[str, Any]) -> dict[str, Any]:
        reader, writer = await asyncio.open_unix_connection(str(tmp_path / "ccu.sock"))
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        reply = json.loads(await reader.readline())
        writer.close()
        return reply

    task = asyncio.create_task(cli.serve())
    try:
        # All three frames are acked into ask-a's inbox while ask-a is not ready.
        await asyncio.wait_for(batch_acked.wait(), 5.0)
        assert acks == ["f-1", "f-2", "f-3"]
        dm_a = hosts_list[0].daemons["ask-a"]
        assert not dm_a.ready

        # While ask-a is not ready, tool calls over ccu.sock and HTTP get a clear starting-up refusal.
        assert await call_sock({"drive": "ask-a", "kind": "show", "subject": "", "data": {}}) == {"refused": STARTING}
        assert await call_sock({"drive": "ask-a", "kind": "ruling", "subject": "x", "data": {"words": "y"}}) == {"refused": STARTING}
        web_port = servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient() as client:
            r = await client.post(
                f"http://127.0.0.1:{web_port}/ccu",
                json={"drive": "ask-a", "kind": "show", "subject": "", "data": {}},
            )
            assert r.status_code == 403 and r.json() == {"refused": STARTING}
            r = await client.get(f"http://127.0.0.1:{web_port}/history?drive=ask-a&before=0")
            assert r.status_code == 503 and r.json() == {"error": STARTING}
            with pytest.raises(httpx.RemoteProtocolError):
                await client.get(f"http://127.0.0.1:{web_port}/stream?drive=ask-a")

        # Mark ask-a ready, flush queued frames, then deliver a fourth frame.
        dm_a.ready = True
        dm_a.started()
        dm_a.resume()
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
        assert dm_a.ready
        assert dm_a.log.queued() == []

        # Verify queued events were applied exactly once, in order, after becoming ready.
        framed = [(e.kind, e.data["frame"]) for e in dm_a.log.events() if "frame" in e.data]
        assert framed == [
            ("owner.said", "f-1"),
            ("owner.said", "f-2"),
            ("owner.edited", "f-3"),
            ("owner.said", "f-4"),
        ]
        by_src = {a.source: a.words for a in dm_a.state.of(Ask)}
        assert by_src[link1] == "first edited"
        assert by_src[link2] == "second"
        assert by_src[link4] == "after replay"
        assert "seq" in await call_sock({"drive": "ask-a", "kind": "ruling", "subject": "x", "data": {"words": "y"}})
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for drives in hosts_list:
            pending = [*(t for dm in drives.daemons.values() for t in dm.running), *drives.tasks]
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
            drives.store.db.close()
        for server in servers:
            server.close()
        slack_server.close()


@pytest.mark.anyio
@pytest.mark.usefixtures("quiet_meta")
async def test_slack_messages_acked_before_crash_mid_replay_survive_without_loss_or_duplication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = DriveLog(tmp_path / "log.db")
    sa, _ = store.append("ask-a", State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    store.append("ask-a", sa, 1.1, "transport.start", intake.TRANSPORT, {})
    sb, _ = store.append("ask-b", State(), 1.2, "lane.configured", "lane-b", {"channel": "C2"})
    store.append("ask-b", sb, 1.3, "transport.start", intake.TRANSPORT, {})
    store.db.close()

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
            if not (hello := await reader.readline()):
                return
            assert json.loads(hello) == {"op": "subscribe"}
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

    hold_a = True
    real_start, real_drives = asyncio.start_server, cli.Drives
    servers: list[asyncio.Server] = []
    hosts_list: list[Drives] = []
    c3_applied = asyncio.Event()

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    def make_drives(*args: Any, **kw: Any) -> Drives:
        drives = real_drives(*args, **kw)
        if hold_a:
            drives.daemons["ask-a"].ready = False
        drives.watchers.append(lambda dr, _b, _a, ev: c3_applied.set() if dr == "ask-a" and ev.data.get("frame") == "c-3" else None)
        hosts_list.append(drives)
        return drives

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
    monkeypatch.setattr(cli, "Drives", make_drives)
    monkeypatch.setattr(cli, "install_ui", lambda *_: asyncio.sleep(0))
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", sock_path)
    monkeypatch.setattr(web, "tailscale", lambda: asyncio.sleep(0, result=None))
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    # First run: ack c-1 and c-2 into ask-a's durable inbox while not ready, then crash before applying.
    first = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(first_acked.wait(), 5.0)
        assert acks == ["c-1", "c-2"]
    finally:
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first
        for dr in hosts_list:
            dr.store.db.close()
        hosts_list.clear()
        for s in servers:
            s.close()
        servers.clear()

    # Verify durability: c-1 and c-2 are in ask-a's inbox on disk and not yet in events.
    probe = DriveLog(tmp_path / "log.db")
    assert [data["frame"] for *_, data in probe.of("ask-a").queued()] == ["c-1", "c-2"]
    assert [e for e in probe.events("ask-a") if e.kind == "owner.said"] == []
    probe.db.close()

    # Second run: simulate c-2 redelivered (unacked at crash) + new c-3; ask-a starts ready and drains once.
    hold_a = False
    acks.remove("c-2")
    frames.append(
        {"id": "c-3", "kind": "message", "user": "U1", "channel": "C1", "ts": "3.0", "link": link3, "text": "three"}
    )
    second = asyncio.create_task(cli.serve())
    try:
        await asyncio.wait_for(second_acked.wait(), 5.0)
        await asyncio.wait_for(c3_applied.wait(), 5.0)
        daemon = hosts_list[0].daemons["ask-a"]
        assert daemon.ready
        assert daemon.log.queued() == []
        asks = [(a.source, a.words) for a in daemon.state.of(Ask)]
        assert asks == [(link1, "one"), (link2, "two"), (link3, "three")]
    finally:
        second.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await second
        for drives in hosts_list:
            pending = [*(t for dm in drives.daemons.values() for t in dm.running), *drives.tasks]
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
            drives.store.db.close()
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
    daemon.log.persist(State(), daemon.state, {}, full=True)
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
    page_help = runner.invoke(main, ["page", "--help"]).output
    assert "ccu check page DOC" in page_help and "Custom blocks do not fold." in page_help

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
    seed = DriveLog(db)
    old_cfg = {"ceilings": {"2": 3500.0}, "meta": 0.15, "zone": "UTC", "caps": 10, "scoped": True}
    seed.append("drive-old", State(), 100.0, "budget.configured", spend.BUDGET, old_cfg)
    raw_row = json.loads(
        seed.db.execute("select data from subjects where drive = 'drive-old' and id = ?", (spend.BUDGET,)).fetchone()[0]
    )
    raw_row.pop("drive", None)
    raw_row.pop("meta_base", None)
    saved_schema = json.loads(
        seed.db.execute("select value from state where drive = 'drive-old' and key = 'schema'").fetchone()[0]
    )
    saved_schema["Budget"].pop("drive", None)
    saved_schema["Budget"].pop("meta_base", None)
    with seed.db:
        seed.db.execute(
            "update subjects set data = ? where drive = 'drive-old' and id = ?", (json.dumps(raw_row), spend.BUDGET)
        )
        seed.db.execute(
            "update state set value = ? where drive = 'drive-old' and key = 'schema'", (json.dumps(saved_schema),)
        )
    seed.db.close()

    (tmp_path / "config.toml").write_text('owner = "U1"\n\n[budget]\nceilings = { "2" = 3500 }\n')

    servers: list[asyncio.Server] = []
    hosts_list: list[Drives] = []
    ready: asyncio.Future[Drives] = asyncio.get_running_loop().create_future()
    real_start, real_drives = asyncio.start_server, cli.Drives

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def no_tailscale() -> None:
        return None

    async def no_ui(drives: Drives) -> None:
        return None

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    async def on_webhook(d: Drives, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
        if not ready.done():
            ready.set_result(d)
        return contextlib.nullcontext()

    def make_drives(*args: Any, **kw: Any) -> Drives:
        drives = real_drives(*args, now=lambda: 100.0, **kw)
        hosts_list.append(drives)
        return drives

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop))
    monkeypatch.setattr(cli, "Drives", make_drives)
    monkeypatch.setattr(cli, "install_ui", no_ui)
    monkeypatch.setattr(cli.webhook, "listen", on_webhook)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", tmp_path / "missing.sock")
    monkeypatch.setattr(intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(web, "tailscale", no_tailscale)
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    task = asyncio.create_task(cli.serve())
    try:
        drives = await asyncio.wait_for(ready, 5.0)
        assert drives.daemons["drive-old"].state[spend.BUDGET].ceilings == {"2": 3500.0}
        assert drives.answer({"kind": "lane.configured", "subject": "lane-a", "data": {"channel": "C0"}}).get("drive") == "lane-a"
        daemon = drives.daemons["lane-a"]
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

        while pending := [*(t for dm in drives.daemons.values() for t in dm.running if not t.done()), *(t for t in drives.tasks if not t.done())]:
            await asyncio.gather(*pending)
        assert not daemon.state.defects
        reopened = DriveLog(db)
        try:
            assert reopened.load("lane-a") == daemon.state
        finally:
            reopened.db.close()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        for drives in hosts_list:
            pending = [*(t for dm in drives.daemons.values() for t in dm.running), *drives.tasks]
            for running_task in pending:
                running_task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            for dm in drives.daemons.values():
                if dm.timer:
                    dm.timer.cancel()
            drives.store.db.close()
        for server in servers:
            server.close()


def test_scoped_cli_daemon_and_index_refuse_legacy_single_log_and_index_drive_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    legacy = tmp_path / "log.db"
    with contextlib.closing((db := Log(legacy)).db):
        db.append(State(), 1.0, "owner.said", "C1/1.0", {"text": "legacy", "channel": "C1"})
    drives = tmp_path / "drives.db"
    with contextlib.closing((store := DriveLog(drives)).db):
        store.append("ask-1", State(), 1.0, "lane.configured", "lane-a", {"channel": "C1"})
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "remember_secrets", lambda: asyncio.sleep(0, result=[]))
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    runner = CliRunner()
    bad_idx = runner.invoke(cli.main, ["index", str(legacy)])
    assert bad_idx.exit_code == 1 and "legacy single-log DB" in bad_idx.output
    ok_idx = runner.invoke(cli.main, ["index", str(drives)])
    assert ok_idx.exit_code == 0 and ok_idx.output.startswith("indexed ")
    bad_daemon = runner.invoke(cli.main, ["daemon"])
    assert bad_daemon.exit_code == 1 and "legacy single-log DB" in bad_daemon.output


@pytest.mark.anyio
async def test_local_cli_without_socket_and_dashboard_read_committed_state_while_writer_loop_is_stalled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "cc-unichat"
    home.mkdir()
    monkeypatch.setattr(cli, "HOME", home)
    for name in ("CCU_URL", "CCU_RUN", "CCU_RUN_FILE", "CCU_DRIVE"):
        monkeypatch.delenv(name, raising=False)

    async def noop(id: str, effect: Effect, state: State) -> Outcome:
        return None

    store = DriveLog(home / "log.db")
    drives = Drives(store, dict.fromkeys(("run.start", "title", "publish", "judge", "react"), noop))
    daemon = drives.open("drive-a")
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"scoped": True})
    daemon.submit("lane.configured", "lane-a", {"model": "opus"})
    daemon.submit("lane.asked", "lane-a", {"text": "wal reader check"})
    ask_id = next(a.id for a in daemon.state.of(Ask) if a.lane == "lane-a")
    daemon.submit("ask.title", ask_id, {"title": "Before paused writer"})
    daemon.submit("ruling", "lane-a", {"words": "wal-probe-token stays indexed", "source": ask_id})
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.gather(*pending)

    assert not (home / "ccu.sock").exists()
    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
        "XDG_STATE_HOME": str(tmp_path),
        "CCU_DRIVE": "drive-a",
    }

    def run_cli(*argv: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", "import ccu; ccu.main()", *argv],
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
        )

    # 1. Real CLI reads saved tables directly via SQLite mode=ro with ccu.sock completely absent.
    for argv in (
        ("show", ask_id),
        ("show",),
        ("show", "--all"),
        ("show", "--list"),
        ("spend",),
        ("spend", "--json"),
        ("log", "--kind", "ruling"),
        ("log", "--text", "wal-probe-token"),
    ):
        res = await asyncio.to_thread(run_cli, *argv)
        assert res.returncode == 0, (argv, res.stderr)
    assert json.loads((await asyncio.to_thread(run_cli, "show", ask_id)).stdout)["title"] == "Before paused writer"
    assert json.loads((await asyncio.to_thread(run_cli, "show", "--list")).stdout)["lane-a"] == "Lane open"
    assert "wal-probe-token" in (await asyncio.to_thread(run_cli, "log", "--text", "wal-probe-token")).stdout

    # 2. Dashboard worker serves reads while writer event loop is stalled in BEGIN IMMEDIATE.
    channel = web.Web(drives)
    urls = await channel.listen(port=0)
    base = urls[0].rstrip("/")

    def get_json(path: str) -> dict[str, Any]:
        req = urllib.request.Request(f"{base}{path}", headers={"X-CCU-Token": channel.token})
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            assert resp.status == 200
            return json.loads(resp.read().decode())

    def get_stream_snapshot() -> dict[str, Any]:
        req = urllib.request.Request(f"{base}/stream?drive=drive-a", headers={"X-CCU-Token": channel.token})
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            assert resp.status == 200
            gz, buf = zlib.decompressobj(31), bytearray()
            while b"\n\n" not in buf:
                chunk = resp.read1(4096)
                assert chunk
                buf.extend(gz.decompress(chunk))
            block = bytes(buf).partition(b"\n\n")[0]
            line = next(ln for ln in block.split(b"\n") if ln.startswith(b"data: "))
            return json.loads(line.removeprefix(b"data: "))

    try:
        assert get_json("/api/drives/drive-a")["name"] == "Before paused writer"

        locked_ev, writer_entering, release_ev = threading.Event(), threading.Event(), threading.Event()
        loop_unblocked = threading.Event()
        holder_info: dict[str, Any] = {}
        probe_info: dict[str, Any] = {}
        writer_loop = asyncio.get_running_loop()

        def hold_write_lock() -> None:
            conn = sqlite3.connect(home / "log.db", isolation_level=None, timeout=30.0)
            try:
                conn.execute("begin immediate")
                locked_ev.set()
                release_ev.wait(timeout=15.0)
                holder_info["released_at"] = time.perf_counter()
                conn.execute("rollback")
            finally:
                if conn.in_transaction:
                    conn.execute("rollback")
                conn.close()

        def probe_during_stall() -> None:
            try:
                assert writer_entering.wait(timeout=10.0)
                writer_loop.call_soon_threadsafe(loop_unblocked.set)
                cli_res = run_cli("show", ask_id)
                assert cli_res.returncode == 0, cli_res.stderr
                probe_info["cli_title"] = json.loads(cli_res.stdout)["title"]
                probe_info["drive_name"] = get_json("/api/drives/drive-a")["name"]
                probe_info["history_ok"] = isinstance(get_json("/history?drive=drive-a").get("history"), list)
                snap = get_stream_snapshot()
                probe_info["stream_name"] = snap["view"]["name"]
                probe_info["reads_end"] = time.perf_counter()
                probe_info["loop_still_blocked"] = not loop_unblocked.is_set()
            except BaseException as exc:
                probe_info["error"] = exc
            finally:
                release_ev.set()

        holder = threading.Thread(target=hold_write_lock, daemon=True)
        probe = threading.Thread(target=probe_during_stall, daemon=True)
        holder.start()
        assert await asyncio.to_thread(locked_ev.wait, 10.0)
        probe.start()
        writer_entering.set()
        # Synchronously stall the writer event loop waiting on SQLite's BEGIN IMMEDIATE lock.
        daemon.submit("ask.title", ask_id, {"title": "After paused writer"})
        await asyncio.to_thread(probe.join, 15.0)
        await asyncio.to_thread(holder.join, 15.0)

        assert "error" not in probe_info, repr(probe_info.get("error"))
        assert probe_info["loop_still_blocked"] is True
        assert probe_info["reads_end"] < holder_info["released_at"]
        assert probe_info["cli_title"] == "Before paused writer"
        assert probe_info["drive_name"] == "Before paused writer"
        assert probe_info["history_ok"] is True
        assert probe_info["stream_name"] == "Before paused writer"

        # Immediately after writer commits and releases, both CLI and dashboard see fresh committed state.
        after_cli = await asyncio.to_thread(run_cli, "show", ask_id)
        assert after_cli.returncode == 0 and json.loads(after_cli.stdout)["title"] == "After paused writer"
        assert (await asyncio.to_thread(get_json, "/api/drives/drive-a"))["name"] == "After paused writer"
        after_snap = await asyncio.to_thread(get_stream_snapshot)
        assert after_snap["view"]["name"] == "After paused writer"
    finally:
        await channel.close()
        for running_task in (pending := list(daemon.running)):
            running_task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_local_cli_reads_defer_remote_transport_imports_and_keep_http_wire(tmp_path: Path) -> None:
    state = tmp_path / "state #?% 1"
    home = state / "cc-unichat"
    home.mkdir(parents=True)
    log = Log(home / "log.db")
    st, _ = log.append(State(), 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT)
    st, _ = log.append(st, 2.0, "lane.configured", "lane-a", {"model": "opus"})
    st, _ = log.append(st, 3.0, "lane.asked", "lane-a", {"text": "check deferred imports"})
    ask_id = next(a.id for a in st.of(Ask) if a.lane == "lane-a")
    log.db.close()

    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {"XDG_STATE_HOME": str(state)}
    guard = (
        "import sys, ccu; ccu.main(); "
        "bad = {'urllib.request', 'urllib.error', 'http.client', 'ssl', 'socket'}; "
        "hit = sorted((bad & sys.modules.keys()) | {m for m in sys.modules if m.startswith('cc_unichat')}); "
        "sys.exit(f'unexpected imports: {hit}' if hit else 0)"
    )
    for argv in (("show",), ("show", ask_id), ("spend",), ("log", "--limit", "2")):
        res = await asyncio.to_thread(
            subprocess.run, [sys.executable, "-c", guard, *argv], env=env, capture_output=True, text=True, timeout=15.0
        )
        assert res.returncode == 0, (argv, res.stderr)

    replies = [
        (200, json.dumps({"id": ask_id, "words": "from-http"}).encode()),
        (403, json.dumps({"refused": "remote-denied"}).encode()),
    ]

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        clen = 0
        while (line := await reader.readline()) and line not in (b"\r\n", b"\n"):
            if line.lower().startswith(b"content-length:"):
                clen = int(line.split(b":", 1)[1].strip())
        if clen:
            await reader.readexactly(clen)
        code, body = replies.pop(0)
        head = (
            f"HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        )
        writer.write(head.encode() + body)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        ok = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", "import ccu; ccu.main()", "show", ask_id],
            env=env | {"CCU_URL": url},
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        assert ok.returncode == 0 and json.loads(ok.stdout) == {"id": ask_id, "words": "from-http"}
        denied = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", "import ccu; ccu.main()", "show", ask_id],
            env=env | {"CCU_URL": url},
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        assert denied.returncode != 0 and "Error: remote-denied" in denied.stderr
    finally:
        server.close()
        await server.wait_closed()


def test_direct_ask_show_matches_daemon_and_uses_indexed_plans(tmp_path: Path) -> None:
    db_path = tmp_path / "log.db"
    log = Log(db_path)
    st, _ = log.append(State(), 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT)
    st = st.put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="main ask", source="ask-1", lane="lane-a"),
        Ask(id="ask-child-open", wait=OWNER, words="open child", source="ask-child-open", lane="lane-a", parent="ask-1"),
        Ask(id="ask-child-closed", wait=None, words="closed child", source="ask-child-closed", lane="lane-a", parent="ask-1"),
        Ask(id="ask-sub", wait=OWNER, words="derived", source="ask-1", lane="lane-a"),
        Decision(id="dec-open", wait=OWNER, ask="ask-1", lane="lane-a", doc={"title": "pick"}),
        Decision(id="dec-withdrawn", wait=None, ask="ask-1", lane="lane-a", doc={"title": "drop"}, closed="withdrawn"),
        Task(id="task-10", wait=until("run-10"), ask="ask-1", lane="lane-a", brief="running task", role="implement", needs={"eta": 1_700_009_000.0}),
        Run(id="run-10", wait=Wait(deadline=1_700_005_000.0), role="implement", about="task-10", lane="lane-a", host="box-1", progress="working", started=1_700_000_100.0, stepped=1_700_000_200.0),
        Task(id="task-11", wait=until("run-11"), ask="ask-1", lane="lane-a", brief="held task", role="implement"),
        Run(id="run-11", wait=until("slot"), role="implement", about="task-11", lane="lane-a", held={"reason": "slot"}),
        Task(id="task-12", wait=OWNER, ask="ask-child-open", lane="lane-a", brief="queued child task", role="implement"),
        Task(id="task-13", wait=OWNER, ask="ask-child-closed", lane="lane-a", brief="closed child task", role="implement"),
        Task(id="task-14", wait=OWNER, ask="ask-1", lane="lane-a", brief="parent task", role="parent"),
        Task(id="task-15", wait=Wait(deadline=1_700_005_000.0), ask="ask-1", lane="lane-a", brief="scheduled task", role="implement"),
        Task(id="task-16", wait=None, ask="ask-1", lane="lane-a", brief="failed dep", role="implement", outcome="failed"),
        Task(id="task-17", wait=OWNER, ask="ask-1", lane="lane-a", brief="blocked on many", role="implement", after=("task-10", "task-12", "task-16", "dec-open", "dec-withdrawn")),
        Task(id="task-18", wait=OWNER, ask="ask-1", lane="lane-a", brief="blocked on blocked", role="implement", after=("task-17",)),
        *(Task(id=f"task-hist-{i}", wait=None, ask=f"ask-hist-{i // 5}", lane="lane-hist", brief="old", outcome="ok") for i in range(400)),
        Post(id="post-1", wait=None, about="ask-1", channel="C1", doc={"title": "first", "blocks": [{"kind": "text", "text": "initial update"}]}, at=1_700_000_300.0, ref="r-1", lands=1_700_008_000.0),
        Post(id="post-2", wait=None, about="ask-child-closed", channel="C1", doc={"title": "child update", "blocks": [{"kind": "text", "text": "child progress"}]}, at=1_700_000_400.0, ref="r-2"),
        Post(id="post-3", wait=None, about="task-10", channel="C1", doc={"title": "task update", "blocks": [{"kind": "text", "text": "worker progress"}]}, at=1_700_000_500.0, ref="r-3", lands=1_700_009_500.0),
        # Newer non-qualifying posts must all be skipped without losing post-3.
        Post(id="post-3.thread", wait=None, about="ask-1", channel="C1", doc={"title": "thread", "blocks": [{"kind": "text", "text": "t"}]}, at=1_700_000_510.0, ref="r-t"),
        Post(id="post-4", wait=None, about="ask-1", channel="C1", doc={"title": "draft", "blocks": [{"kind": "text", "text": "d"}]}, at=1_700_000_520.0, ref="r-d", draft=True),
        Post(id="post-5", wait=None, about="ask-1", channel="C1", doc={"title": "gone", "blocks": [{"kind": "text", "text": "g"}]}, at=1_700_000_530.0, ref="r-g", gone=True),
        Post(id="post-6", wait=None, about="ask-1", channel="C1", doc={"title": "returned", "blocks": [{"kind": "text", "text": "r"}]}, at=1_700_000_540.0, ref="r-r", returned=("redo",)),
        Post(id="post-7", wait=None, about="ask-1", channel="C1", doc={"title": "unref", "blocks": [{"kind": "text", "text": "u"}]}, at=1_700_000_550.0, ref=None),
        Post(id="post-8", wait=None, about="dec-open", channel="C1", doc={"title": "decision card", "blocks": [{"kind": "text", "text": "c"}]}, at=1_700_000_560.0, ref="r-dec"),
    )
    daemon = Daemon(log, {})
    try:
        daemon.finish(State(st.subjects, st.seq + 1))

        def check_parity(sid: str) -> dict[str, Any]:
            expected = json.loads(json.dumps(daemon.answer({"kind": "show", "subject": sid}), default=sorted))
            actual = json.loads(json.dumps(ro.read_request(db_path, "show", sid, {}), default=sorted))
            assert actual == expected
            return actual

        # 1. Recent-post path (< 256 trailing posts) matches daemon show exactly.
        got = check_parity("ask-1")
        assert [r["task"] for r in got["running"]] == ["task-10", "task-11", "task-12", "task-17", "task-18"]
        assert got["last_told"]["post"] == "post-3" and "lands" in got["last_told"]
        by_task = {r["task"]: r for r in got["running"]}
        assert by_task["task-17"]["blocked_by"] == {
            "task-10": "running",
            "task-12": "queued",
            "task-16": "failed",
            "dec-open": "open",
            "dec-withdrawn": "withdrawn",
        }
        assert by_task["task-18"]["blocked_by"] == {"task-17": "blocked"}
        assert "running" not in check_parity("ask-sub")

        # 2. Historical-post path (>= 256 trailing irrelevant posts on other asks) still finds post-3 without truncation.
        st2 = st.put(
            *(Post(id=f"post-other-{i}", wait=None, about=f"ask-hist-{i % 50}", channel="C2", doc={"title": "other", "blocks": [{"kind": "text", "text": "o"}]}, at=1_700_001_000.0 + i, ref=f"ro-{i}") for i in range(300))
        )
        daemon.finish(State(st2.subjects, st.seq + 2))
        got2 = check_parity("ask-1")
        assert got2["last_told"]["post"] == "post-3"

        # 3. Verify actual query plans avoid full table / subjects_kind scans on open rows and ask posts.
        with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as qdb:
            open_plan = " | ".join(r[3] for r in qdb.execute("explain query plan select data from subjects indexed by subjects_open where json_valid(data) and json_extract(data, '$.wait') is not null and kind = 'Task' and json_extract(data, '$.lane') = 'lane-a' and json_extract(data, '$.ask') in ('ask-1')"))
            assert "subjects_open" in open_plan and "subjects_kind" not in open_plan and "SCAN subjects " not in open_plan
            about_plan = " | ".join(r[3] for r in qdb.execute("explain query plan select rowid, id, data from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = 'ask-1' and kind = 'Post' and rowid > 0 order by rowid desc"))
            assert "subjects_about" in about_plan and "TEMP B-TREE" not in about_plan
            join_plan = " | ".join(r[3] for r in qdb.execute("explain query plan select p.rowid, p.id, p.data from subjects s cross join subjects p on json_valid(p.data) and json_extract(p.data, '$.about') is not null and json_extract(p.data, '$.about') = '' || s.id and p.kind = 'Post' where json_valid(s.data) and json_extract(s.data, '$.ask') is not null and json_extract(s.data, '$.ask') = 'ask-1' and s.kind not in ('Decision','Approval','PastQueue','Raise') and p.rowid > 0 order by p.rowid desc"))
            assert "subjects_ask" in join_plan and "subjects_about" in join_plan
    finally:
        daemon.log.db.close()


def test_daily_and_open_all_ro_reads_use_bounded_indexes_and_match_canonical_results(tmp_path: Path) -> None:
    zone, at = "America/Los_Angeles", 1_700_050_000.0
    start, end = spend.bounds(at, zone)

    def build(name: str, n_closed: int) -> tuple[Path, State, list[str], list[str]]:
        plan = spend.Budget(
            id=spend.BUDGET,
            wait=Wait(deadline=end),
            ceilings={"0": 5000.0, "1": 3000.0, "2": 3500.0},
            meta=0.15,
            zone=zone,
            drive=1000.0,
        )
        subjects: list[Subject] = [
            plan,
            Ask(id="ask-old-drive", wait=None, words="Old closed drive", source="C0/0", lane="lane-old"),
            Run(
                id="run-before-midnight",
                wait=None,
                role="owner",
                about="ask-old-drive",
                lane="lane-old",
                started=start - 60.0,
                finished=start - 0.001,
                dollars=99.0,
                outcome="ok",
            ),
            Change(
                id="acme/repo#1",
                wait=None,
                repo="acme/repo",
                number=1,
                ask="ask-old-drive",
                lane="lane-old",
                head="h1",
                active=start - 0.001,
                status="merged",
            ),
            Post(id="post-before", wait=None, about="ask-old-drive", channel="C0", doc={"title": "old"}, at=start - 0.001, done=True),
        ]
        for i in range(n_closed):
            ts = start - 10.0 - i * 0.001
            subjects.extend(
                (
                    Task(
                        id=f"task-hist-{i}",
                        wait=None,
                        ask="ask-old-drive",
                        lane="lane-old",
                        brief="old",
                        role="implement",
                        needs={"node": "work"} if i % 4 == 0 else {},
                        outcome="ok",
                    ),
                    Run(
                        id=f"run-hist-{i}",
                        wait=None,
                        role="owner",
                        about="ask-old-drive",
                        lane="lane-old",
                        started=ts - 10.0,
                        finished=ts,
                        dollars=5.0,
                        outcome="ok",
                    ),
                    Change(
                        id=f"acme/repo#{100 + i}",
                        wait=None,
                        repo="acme/repo",
                        number=100 + i,
                        ask="ask-old-drive",
                        lane="lane-old",
                        head=f"h{i}",
                        active=ts,
                        status="merged",
                    ),
                    Post(id=f"post-hist-{i}", wait=None, about="ask-old-drive", channel="C0", doc={"title": "h"}, at=ts, done=True),
                )
            )
        # Interleave open subjects and today's runs in non-index rowid order (lane-z before lane-a; late finished before midnight).
        subjects.extend(
            (
                Lane(id="lane-z", wait=OWNER, channel="C1"),
                Ask(id="ask-drive", wait=until("task-w1"), words="Synthetic drive", source="C1/1", lane="lane-z"),
                Task(
                    id="task-w1",
                    wait=until("run-open-1"),
                    ask="ask-drive",
                    lane="lane-z",
                    brief="work item",
                    role="implement",
                    needs={"node": "work"},
                ),
                Run(
                    id="run-fin-late-row-early",
                    wait=None,
                    role="owner",
                    about="ask-drive",
                    lane="lane-z",
                    started=start + 10.0,
                    finished=end - 0.001,
                    dollars=7.0,
                    tokens={"m/in": 10},
                    outcome="ok",
                ),
                Run(
                    id="run-open-1",
                    wait=Wait(deadline=at + 600.0),
                    role="owner",
                    about="task-w1",
                    lane="lane-z",
                    started=start - 3600.0,
                    finished=None,
                    dollars=12.5,
                    tokens={"m/in": 20},
                ),
                Run(
                    id="run-fin-midnight",
                    wait=None,
                    role="implement",
                    about="task-w1",
                    lane="lane-z",
                    started=start - 30.0,
                    finished=start,
                    dollars=4.0,
                    stream="s1",
                    outcome="ok",
                ),
                Lane(id="lane-a", wait=OWNER, channel="C2"),
                Run(
                    id="run-held-1",
                    wait=until(spend.BUDGET),
                    role="implement",
                    about="task-w1",
                    lane="lane-z",
                    held={"run": "run-held-1"},
                    dollars=50.0,
                ),
                Run(
                    id="run-next-midnight",
                    wait=None,
                    role="owner",
                    about="ask-drive",
                    lane="lane-z",
                    started=end - 30.0,
                    finished=end,
                    dollars=33.0,
                    outcome="ok",
                ),
                Run(
                    id="run-tomorrow",
                    wait=None,
                    role="owner",
                    about="ask-drive",
                    lane="lane-z",
                    started=end + 10.0,
                    finished=end + 60.0,
                    dollars=44.0,
                    outcome="ok",
                ),
                Change(
                    id="acme/repo#2",
                    wait=None,
                    repo="acme/repo",
                    number=2,
                    ask="ask-drive",
                    lane="lane-z",
                    head="h2",
                    active=start,
                    status="merged",
                ),
                Change(
                    id="acme/repo#3",
                    wait=None,
                    repo="acme/repo",
                    number=3,
                    ask="ask-drive",
                    lane="lane-z",
                    head="h3",
                    active=end,
                    status="merged",
                ),
                Post(id="post-midnight", wait=None, about="ask-drive", channel="C1", doc={"title": "done"}, at=start, done=True),
                Post(id="post-next-midnight", wait=None, about="ask-drive", channel="C1", doc={"title": "done2"}, at=end, done=True),
            )
        )
        state = State(MappingProxyType({s.id: s for s in subjects}), 100)
        db_path = tmp_path / f"{name}.db"
        log = Log(db_path)
        try:
            with log.db:
                log.persist(State(), state, {}, full=True)
        finally:
            log.db.close()
        open_order = [s.id for s in subjects if s.open]
        run_order = ["run-fin-late-row-early", "run-open-1", "run-fin-midnight", "run-held-1", "run-next-midnight", "run-tomorrow"]
        return db_path, state, open_order, run_order

    def measure(db_path: Path, state: State, open_order: list[str], run_order: list[str]) -> tuple[dict[str, int], list[str]]:
        db = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None)
        traced: list[str] = []
        ticks: dict[str, int] = {}
        try:
            assert list(ro._open(db)) == open_order
            assert [r["id"] for r in ro._runs_today(db, start)] == run_order

            def run_counted(label: str, fn: Any) -> Any:
                n = [0]
                db.set_trace_callback(traced.append)
                db.set_progress_handler(lambda: n.__setitem__(0, n[0] + 1) or 0, 1)
                try:
                    return fn()
                finally:
                    db.set_progress_handler(None, 0)
                    db.set_trace_callback(None)
                    ticks[label] = n[0]

            got_spend = run_counted("spend", lambda: ro.read_spend(db, at, spend.PROFILES))
            got_hosts = run_counted("hosts", lambda: ro.read_show(db, "", {"json": True}, at, spend.PROFILES))
            got_summary = run_counted("summary", lambda: ro.read_show(db, "", {}, at, spend.PROFILES))
            got_all = run_counted("all", lambda: ro.read_show(db, "", {"full": True}, at, spend.PROFILES))

            assert got_spend == spend.summary(state, at)
            assert got_hosts == spend.hosts(state, at)
            assert got_summary == {"text": spend.attention(state)}
            assert got_all == {"text": spend.live(state, at)}
            assert got_spend["dollars"] == 23.5
            assert got_spend["released"] == 1 and got_spend["held"] == ["run-held-1"]
            assert [x["run"] for x in got_spend["local"]] == ["run-fin-late-row-early", "run-open-1", "run-next-midnight"]
            assert got_spend["per_merged_change"] == 23.5 and got_spend["per_answered_ask"] == 23.5
            assert got_spend["ceilings"]["drive Synthetic drive (ask-drive)"] == [23.5, 1000.0]

            plans: list[str] = []
            for sql in dict.fromkeys(q for q in traced if "from subjects" in q.lower()):
                plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN " + sql).fetchall()]
                plans.extend(plan)
                assert not any(step == "SCAN subjects" for step in plan), (sql, plan)
                if "kind = 'Raise'" not in sql:
                    assert not any("subjects_kind" in step for step in plan), (sql, plan)
            return ticks, plans
        finally:
            db.close()

    small_ticks, _ = measure(*build("small", 20))
    large_ticks, plans = measure(*build("large", 2_000))
    for label in ("spend", "hosts", "summary", "all"):
        assert large_ticks[label] <= small_ticks[label] * 2, (label, small_ticks[label], large_ticks[label])
    joined = "\n".join(plans)
    for idx in ("subjects_open", "subjects_run_finished", "subjects_work", "subjects_merged", "subjects_done_post"):
        assert idx in joined, (idx, plans)


def test_direct_reader_open_card_and_ask_order_parity_with_daemon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.setattr(ro, "now_fn", lambda: 1000.0)
    open_pr, closed_pr = "yasyf/cc-unichat#77", "yasyf/cc-unichat#78"
    task_z = Task(id="task-100.z", wait=OWNER, ask="ask-100", lane="lane-a", brief="Tied z", after=("dec-11",))
    task_a = Task(
        id="task-100.a", wait=OWNER, ask="ask-100", lane="lane-a", brief="Tied a", after=("dec-11", "dec-12")
    )
    task_m = Task(id="task-100.m", wait=OWNER, ask="ask-100", lane="lane-a", brief="Tied m", after=("dec-10",))
    live = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-100", wait=OWNER, lane="lane-a", words="Tie and card parity", source="ask-100"),
        Decision(id="dec-10", wait=None, ask="ask-100", lane="lane-a", answer="Ship", doc={"title": "Answered dep"}),
        Decision(id="dec-11", wait=None, ask="ask-100", lane="lane-a", closed="withdrawn", doc={"title": "Gone dep"}),
        Change(
            id=closed_pr,
            wait=None,
            repo="yasyf/cc-unichat",
            number=78,
            ask="ask-100",
            lane="lane-a",
            head="h78",
            active=800.0,
            status="closed",
            title="Closed red PR",
            checks={"ci": "failure"},
        ),
        Approval(
            id="dec-12",
            wait=None,
            ask="ask-100",
            lane="lane-a",
            answer="Ship",
            doc={"title": "Closed PR approval"},
            change=closed_pr,
        ),
        Decision(id="dec-200", wait=OWNER, ask="ask-100", lane="lane-a", doc={"title": "Open choice", "blocks": []}),
        Change(
            id=open_pr,
            wait=until("dec-201"),
            repo="yasyf/cc-unichat",
            number=77,
            ask="ask-100",
            lane="lane-a",
            head="h77",
            active=900.0,
            title="Open PR card",
            approval="dec-201",
        ),
        Approval(id="dec-201", wait=OWNER, ask="ask-100", lane="lane-a", doc={"title": "", "blocks": []}, change=open_pr),
        task_z,
        task_a,
        task_m,
    )
    # Touch task_z after creation to exercise in-memory State.active vs SQLite rowid order.
    live = live.put(replace(task_z, title="Tied z updated"))
    daemon = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1000.0)
    daemon.state = live
    daemon.log.persist(State(), daemon.state, {}, full=True)
    committed = Daemon(Log(tmp_path / "log.db"), {}, now=lambda: 1000.0)
    try:
        runner = CliRunner()
        bare = runner.invoke(main, ["show"])
        full = runner.invoke(main, ["show", "--all"])
        asked = runner.invoke(main, ["show", "ask-100"])
        listed = runner.invoke(main, ["show", "--list", "ask-100"])
        assert all(r.exit_code == 0 for r in (bare, full, asked, listed))

        for source in (daemon, committed):
            assert bare.output.rstrip("\n") == source.answer({"kind": "show", "subject": "", "data": {}})["text"]
            assert (
                full.output.rstrip("\n")
                == source.answer({"kind": "show", "subject": "", "data": {"full": True}})["text"]
            )
            want_ask = json.loads(
                json.dumps(source.answer({"kind": "show", "subject": "ask-100", "data": {}}), default=sorted)
            )
            got_ask = json.loads(asked.output)
            assert got_ask == want_ask
            assert [row["task"] for row in got_ask["running"]] == [row["task"] for row in want_ask["running"]]
            want_list = source.answer({"kind": "show", "subject": "ask-100", "data": {"list": True}})
            assert list(json.loads(listed.output).items()) == list(want_list.items())

        # Closed dependencies used for blockers never leak into waiting/open cards; all open cards remain.
        waiting_section = bare.output.split("Holds:")[0]
        open_cards_section = full.output.split("Open cards ")[1]
        assert "Waiting on you (2):" in waiting_section
        assert open_cards_section.startswith("(2):\n")
        for kept in ("dec-200", "Open choice", open_pr, "Open PR card"):
            assert kept in waiting_section and kept in open_cards_section
        for closed_tok in ("dec-10", "Answered dep", "dec-11", "Gone dep", "dec-12", "Closed PR approval", closed_pr):
            assert closed_tok not in waiting_section and closed_tok not in open_cards_section
        assert "Faults: none" in bare.output
        assert (
            "Blocked (2):\n"
            "  task-100.a  builder  lane-a  blocked by dec-11 (withdrawn)\n"
            "  task-100.z  builder  lane-a  blocked by dec-11 (withdrawn)\n"
        ) in bare.output
        assert [row["task"] for row in json.loads(asked.output)["running"]] == [
            "task-100.a",
            "task-100.m",
            "task-100.z",
        ]
        assert json.loads(asked.output)["running"][0]["blocked_by"] == {"dec-11": "withdrawn"}

        # Even if a task is closed and reopened in memory (changing active order), show ASK order stays identical.
        reopened = live.put(replace(task_z, wait=None)).put(replace(task_z, title="Tied z updated", wait=OWNER))
        daemon.state = reopened
        want_reopened = json.loads(
            json.dumps(daemon.answer({"kind": "show", "subject": "ask-100", "data": {}}), default=sorted)
        )
        assert json.loads(asked.output) == want_reopened
    finally:
        committed.log.db.close()
        daemon.log.db.close()


def test_cli_help_and_errors_defer_cc_unichat_imports() -> None:
    guard = (
        "import sys, ccu\n"
        "try:\n"
        "    ccu.main()\n"
        "except SystemExit as e:\n"
        "    code = e.code if isinstance(e.code, int) else 0\n"
        "else:\n"
        "    code = 0\n"
        "bad = {'httpx', 'asyncio', 'jsonschema', 'spawnllm'}\n"
        "if sys.argv[1:] == ['--help']:\n"
        "    bad.add('ccu.ro')\n"
        "hit = sorted((bad & sys.modules.keys()) | {m for m in sys.modules if m.startswith('cc_unichat')})\n"
        "if hit:\n"
        "    sys.stderr.write(f'unexpected imports: {hit}\\n')\n"
        "    sys.exit(99)\n"
        "sys.exit(code)\n"
    )
    cases = (
        (["--help"], 0),
        (["--version"], 0),
        (["show", "--help"], 0),
        (["task", "--help"], 0),
        (["drive", "check", "--help"], 0),
        (["return-preflight", "--help"], 0),
        (["no-such-cmd"], 2),
    )
    for argv, want_rc in cases:
        ran = subprocess.run([sys.executable, "-c", guard, *argv], capture_output=True, text=True, timeout=15.0)
        assert ran.returncode == want_rc, (argv, ran.stderr)
        if argv in (["--help"], ["show", "--help"]):
            assert "Waiting work, or one subject as JSON." in ran.stdout
            assert "Print waiting work" not in ran.stdout
    for argv in (["--help"], ["return-preflight", "--help"]):
        mod_ran = subprocess.run([sys.executable, "-m", "cc_unichat", *argv], capture_output=True, text=True, timeout=15.0)
        assert mod_ran.returncode == 0, mod_ran.stderr
    assert "return-preflight" in cli.main.commands and {"handover", "serve"}.isdisjoint(cli.main.commands)


@pytest.mark.anyio
async def test_thin_schedule_bypasses_click_and_preserves_cli_fallbacks(tmp_path: Path) -> None:
    home = tmp_path / "cc-unichat"
    home.mkdir()
    seen: list[dict[str, Any]] = []

    async def capture(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        seen.append(json.loads((await reader.readline()).decode()))
        writer.write(b'{"seq": 7}\n')
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    env = {k: v for k, v in os.environ.items() if not k.startswith("CCU_")} | {
        "XDG_STATE_HOME": str(tmp_path),
        "CCU_DRIVE": "ask-1",
    }
    guard = (
        "import sys, ccu; ccu.main(); "
        "bad = {'click', 'ccu.cli', 'ccu.ro'}; "
        "hit = sorted((bad & sys.modules.keys()) | {m for m in sys.modules if m.startswith('cc_unichat')}); "
        "sys.exit(f'unexpected imports: {hit}' if hit else 0)"
    )
    async with await asyncio.start_unix_server(capture, home / "ccu.sock"):
        cases = (
            (["schedule", "task-1", "--priority", "0"], {"drive": "ask-1", "priority": 0, "run": None}),
            (
                ["schedule", "task-1", "--priority", "-2", "--ledger", "note"],
                {"drive": "ask-1", "ledger": "note", "priority": -2, "run": None},
            ),
            (
                ["schedule", "task-1", "--after", "task-2", "--after", "task-5"],
                {"after": ["task-2", "task-5"], "drive": "ask-1", "run": None},
            ),
            (["schedule", "task-1", "--clear-after"], {"after": [], "drive": "ask-1", "run": None}),
        )
        for argv, want_data in cases:
            ran = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-c", guard, *argv],
                env=env,
                capture_output=True,
                text=True,
                timeout=15.0,
            )
            assert ran.returncode == 0 and json.loads(ran.stdout) == {"seq": 7}, (argv, ran.stderr)
            assert seen[-1] == {"drive": "ask-1", "kind": "task.updated", "subject": "task-1", "data": want_data}
        eq = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-c", "import ccu; ccu.main()", "schedule", "task-1", "--priority=4"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        assert eq.returncode == 0 and json.loads(eq.stdout) == {"seq": 7} and seen[-1]["data"]["priority"] == 4
        for bad_argv, want_rc in (
            (["schedule", "task-1"], 2),
            (["schedule", "task-1", "--after", "task-2", "--clear-after"], 2),
            (["schedule", "--help"], 0),
        ):
            res = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, "-c", "import ccu; ccu.main()", *bad_argv],
                env=env,
                capture_output=True,
                text=True,
                timeout=15.0,
            )
            assert res.returncode == want_rc, (bad_argv, res.stderr)


@pytest.mark.anyio
async def test_serve_event_driven_wal_checkpoint_and_shutdown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    store_init = DriveLog(tmp_path / "log.db")
    store_init.db.execute("insert into state values ('ask-1', 'seq', '1')")
    store_init.db.execute("insert into events values (1, 'ask-1', 1.0, 'owner.said', 'C1/1', '{\"text\":\"hello\"}')")
    store_init.db.execute("insert into state values ('ask-1', 'search.below', '2')")
    store_init.db.commit()
    store_init.db.close()
    (tmp_path / "config.toml").write_text('owner = "U1"\n')

    seen: dict[str, Any] = {}
    steps: list[None] = []
    ready: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
    real_start = asyncio.start_server
    servers: list[asyncio.Server] = []
    orig_step = cli.WalCheckpointer._step

    def traced_step(self: cli.WalCheckpointer) -> None:
        orig_step(self)
        steps.append(None)

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def noop(*_: Any, **__: Any) -> None:
        return None

    async def on_webhook(running: Any, *_: Any) -> contextlib.AbstractAsyncContextManager[None]:
        seen["autockpt"] = int(running.store.db.execute("pragma wal_autocheckpoint").fetchone()[0])
        seen["ckpt_alive"] = sum(1 for t in threading.enumerate() if t.name == "ccu-wal-checkpoint" and t.is_alive())
        if not ready.done():
            ready.set_result(running)
        return contextlib.nullcontext()

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "WAL_CHECKPOINT_INTERVAL", 0.02)
    monkeypatch.setattr(cli.WalCheckpointer, "_step", traced_step)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop))
    monkeypatch.setattr(cli, "install_ui", noop)
    monkeypatch.setattr(cli.webhook, "listen", on_webhook)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", tmp_path / "missing.sock")
    monkeypatch.setattr(intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(web, "tailscale", noop)
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    task = asyncio.create_task(cli.serve())
    try:
        running = await asyncio.wait_for(ready, 5.0)
        assert seen["autockpt"] == 0 and seen["ckpt_alive"] == 1
        assert running.store.on_commit is not None

        async def wait_steps(above: int) -> None:
            deadline = asyncio.get_running_loop().time() + 2.0
            while len(steps) <= above:
                assert asyncio.get_running_loop().time() < deadline, steps
                await asyncio.sleep(0.01)

        # Startup kick runs once, then idle produces zero further checkpoint polling.
        await wait_steps(0)
        idle_n = len(steps)
        await asyncio.sleep(0.12)
        assert len(steps) == idle_n, "idle checkpointer should not poll"

        # Actual append and search backfill each kick checkpointing.
        running.open("ask-1").submit("owner.said", "web/1", {"text": "kick append"})
        await wait_steps(idle_n)
        n_append = len(steps)
        assert running.store.fill(steps=1) >= 1
        await wait_steps(n_append)

        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    finally:
        if not task.done():
            task.cancel()
            with contextlib.suppress(BaseException):
                await task
        for server in servers:
            server.close()
            await server.wait_closed()
    assert not any(t.name == "ccu-wal-checkpoint" and t.is_alive() for t in threading.enumerate())


@pytest.mark.anyio
async def test_wal_checkpointer_fails_loudly_and_stops_serving(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sqlite3
    import threading

    DriveLog(tmp_path / "log.db").db.close()
    (tmp_path / "config.toml").write_text('owner = "U1"\n')
    real_start = asyncio.start_server
    servers: list[asyncio.Server] = []

    async def start_server(callback: Any, host: Any, port: Any, **kw: Any) -> asyncio.Server:
        server = await real_start(callback, host, 0, **kw)
        servers.append(server)
        return server

    async def noop(*_: Any, **__: Any) -> None:
        return None

    async def on_webhook(*_: Any) -> contextlib.AbstractAsyncContextManager[None]:
        return contextlib.nullcontext()

    def always_fail(self: cli.WalCheckpointer) -> None:
        raise sqlite3.OperationalError("persistent checkpoint failure")

    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(cli, "WAL_CHECKPOINT_INTERVAL", 0.01)
    monkeypatch.setattr(cli.WalCheckpointer, "_step", always_fail)
    monkeypatch.setattr(cli, "EXECUTORS", dict.fromkeys(cli.EXECUTORS, noop))
    monkeypatch.setattr(cli, "install_ui", noop)
    monkeypatch.setattr(cli.webhook, "listen", on_webhook)
    monkeypatch.setattr(changes, "REPOS", {})
    monkeypatch.setattr(intake, "SOCKET", tmp_path / "missing.sock")
    monkeypatch.setattr(intake, "subscriber", lambda *_: noop)
    monkeypatch.setattr(web, "tailscale", noop)
    monkeypatch.setattr(asyncio, "start_server", start_server)
    monkeypatch.setenv("CCU_LOG_LOCK", str(tmp_path / "log.lock"))

    try:
        with pytest.raises(sqlite3.OperationalError, match="persistent checkpoint failure"):
            await asyncio.wait_for(cli.serve(), 5.0)
    finally:
        for server in servers:
            server.close()
            await server.wait_closed()
    err = capsys.readouterr().err
    assert "persistent checkpoint failure" in err and err.count("wal checkpoint failed") == 1
    assert not any(t.name == "ccu-wal-checkpoint" and t.is_alive() for t in threading.enumerate())
