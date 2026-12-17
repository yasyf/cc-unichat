from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, drive, hosts, pages, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Hold, Lane, Run, State, Subject, Task, Wait, until
from cc_unichat.sim.grade import dangling, stalled
from tests.test_reduce import ASKED, Story, refusal


def refuse_start(state: State, subject: str, raw: dict[str, Any]) -> str | None:
    return refusal(state, {"kind": "drive.started", "subject": subject, "data": {"drive": raw}}, local=True)


def refuse_revise(state: State, subject: str, raw: dict[str, Any]) -> str | None:
    return refusal(state, {"kind": "drive.revised", "subject": subject, "data": {"revise": raw}}, local=True)


def valid_drive() -> dict[str, Any]:
    return {
        "deliverable": "Benchmark query plans and choose storage engine",
        "kinds": {
            "research": {
                "worker": "research",
                "criteria": [{"text": "Cite measured latency and memory"}],
            },
            "experiment": {
                "worker": "builder",
                "criteria": [{"text": "Reproducible throughput table", "check": "bench"}],
                "checks": [{"id": "bench", "command": "pytest -q tests/bench"}],
            },
            "teardown": {
                "worker": "operator",
                "criteria": [{"text": "Confirm all sandbox VMs terminated"}],
                "verify": True,
            },
        },
        "items": [
            {"id": "r1", "kind": "research", "brief": "Profile engine A read path"},
            {"id": "r2", "kind": "research", "brief": "Profile engine B write path"},
            {
                "id": "exp1",
                "kind": "experiment",
                "brief": "Run synthetic benchmark on sandbox VM",
                "teardown": "cleanup",
            },
            {
                "id": "j1",
                "worker": "job",
                "brief": "Run baseline unit tests",
                "command": "pytest -q",
                "criteria": [{"text": "Baseline green", "check": "suite"}],
                "checks": [{"id": "suite", "command": "pytest -q tests/smoke"}],
            },
            {"id": "cleanup", "kind": "teardown", "brief": "Terminate sandbox VMs from exp1", "after": ["exp1"]},
            {
                "id": "impl1",
                "worker": "implement",
                "repo": "yasyf/cc-unichat",
                "effort": "high",
                "brief": "Implement chosen storage engine",
                "after": ["r1", "r2"],
                "priority": 5,
                "advances": "storage engine",
                "pick": "engine choice",
                "group": "core",
                "needs": {"eta": 1900000000.0, "tag": "v1"},
                "criteria": [
                    {"text": "All engine tests pass", "check": "unit"},
                    {"text": "No regressions in query planner"},
                ],
                "checks": [{"id": "unit", "command": "pytest tests/engine"}],
            },
        ],
    }


def make_invalid_cases() -> list[tuple[str, dict[str, Any], str, str]]:
    cases: list[tuple[str, dict[str, Any], str, str]] = []

    def add(name: str, mut: Any, code: str, offending: str) -> None:
        d = valid_drive()
        mut(d)
        cases.append((name, d, code, offending))

    add("top-edges-rejected", lambda d: d.update({"edges": [{"from": "r1", "to": "r2"}]}), "schema", "drive")
    add("limits-local-rejected", lambda d: d.update({"limits": {"local": 2}}), "schema", "limits")
    add("limits-zero-rejected", lambda d: d.update({"limits": {"workers": 0}}), "schema", "limits.workers")
    add("limits-bool-rejected", lambda d: d.update({"limits": {"jobs": True}}), "schema", "limits.jobs")
    add("unknown-item-after", lambda d: d["items"][-1].update({"after": ["ghost"]}), "unknown_endpoint", "impl1")
    add("self-cycle", lambda d: d["items"][0].update({"after": ["r1"]}), "cycle", "r1")
    add("multi-node-cycle", lambda d: d["items"][0].update({"after": ["impl1"]}), "cycle", "r1")
    add(
        "worker-object-rejected",
        lambda d: d["items"].append({"id": "wobj", "worker": {"role": "builder"}, "brief": "Bad worker"}),
        "schema",
        "wobj",
    )
    add("produces-rejected", lambda d: d["items"][0].update({"produces": "note"}), "schema", "r1")
    add("item-deliverable-alias-rejected", lambda d: d["items"][0].update({"deliverable": "note"}), "schema", "r1")
    add("acceptance-alias-rejected", lambda d: d["items"][0].update({"acceptance": ["ok"]}), "schema", "r1")
    add("reviewer-role-alias-rejected", lambda d: d["items"][0].update({"reviewer_role": "review"}), "schema", "r1")
    add("card-marker-not-in-compiler", lambda d: d["items"][0].update({"card": True}), "schema", "r1")
    add("doc-predraft-rejected", lambda d: d["items"][0].update({"doc": {"title": "t", "blocks": []}}), "schema", "r1")
    add("research-editorial-field-rejected", lambda d: d["items"][0].update({"research": ["RS1"]}), "schema", "r1")
    add(
        "criteria-string-list-rejected",
        lambda d: d["items"].append({"id": "cstr", "worker": "builder", "brief": "Bad", "criteria": ["Fast"]}),
        "schema",
        "cstr",
    )
    add(
        "criteria-extra-key-rejected",
        lambda d: d["items"].append(
            {"id": "cext", "worker": "builder", "brief": "Bad", "criteria": [{"id": "c1", "text": "Fast"}]}
        ),
        "schema",
        "cext",
    )
    add(
        "checks-string-list-rejected",
        lambda d: d["items"].append({"id": "kstr", "worker": "builder", "brief": "Bad", "checks": ["pytest"]}),
        "schema",
        "kstr",
    )
    add(
        "checks-det-judgment-object-rejected",
        lambda d: d["items"].append(
            {"id": "kobj", "worker": "builder", "brief": "Bad", "checks": {"deterministic": [], "judgment": []}}
        ),
        "schema",
        "kobj",
    )
    add(
        "checks-extra-repo-key-rejected",
        lambda d: d["items"].append(
            {
                "id": "krepo",
                "worker": "builder",
                "brief": "Bad",
                "checks": [{"id": "c1", "command": "pytest", "repo": "yasyf/cc-unichat"}],
            }
        ),
        "schema",
        "krepo",
    )
    add(
        "verify-object-rejected",
        lambda d: d["items"].append({"id": "vobj", "worker": "builder", "brief": "Bad", "verify": {"role": "review"}}),
        "schema",
        "vobj",
    )
    add(
        "criterion-unknown-check-ref",
        lambda d: d["items"].append(
            {
                "id": "bad-ref",
                "worker": "builder",
                "brief": "Bad ref",
                "criteria": [{"text": "Passes", "check": "missing"}],
                "checks": [{"id": "other", "command": "echo ok"}],
            }
        ),
        "unverified_criteria",
        "bad-ref",
    )
    add(
        "unchecked-criterion-verify-false",
        lambda d: d["items"].append({"id": "bad-over", "kind": "research", "brief": "No verify", "verify": False}),
        "schema",
        "bad-over",
    )
    add(
        "item-resources-rejected",
        lambda d: d["items"].append(
            {"id": "rfield", "worker": "builder", "brief": "Legacy resources", "resources": ["cloud-vm"]}
        ),
        "schema",
        "rfield",
    )
    add(
        "kind-resources-rejected",
        lambda d: d["kinds"]["experiment"].update({"resources": ["cloud-vm"]}),
        "schema",
        "kinds.experiment",
    )
    add(
        "teardown-dict-rejected",
        lambda d: d["items"][2].update({"teardown": {"item": "cleanup"}}),
        "schema",
        "exp1",
    )
    add("teardown-self-cycle", lambda d: d["items"][2].update({"teardown": "exp1"}), "cycle", "exp1")
    add("teardown-upstream-cycle", lambda d: d["items"][-1].update({"teardown": "r1"}), "cycle", "impl1")
    add("teardown-missing", lambda d: d["items"][2].update({"teardown": "nonexistent"}), "missing_teardown", "exp1")
    add(
        "item-id-dot-rejected",
        lambda d: d["items"].append({"id": "a.review", "worker": "builder", "brief": "Dotted item"}),
        "schema",
        "items[6]",
    )
    add(
        "check-id-dot-rejected",
        lambda d: d["items"].append(
            {"id": "dotchk", "worker": "builder", "brief": "Dotted check", "checks": [{"id": "c.1", "command": "true"}]}
        ),
        "schema",
        "dotchk",
    )
    add(
        "needs-reserved-always-after-rejected",
        lambda d: d["items"].append(
            {"id": "res-n", "worker": "builder", "brief": "Sneak", "needs": {"always_after": ["ghost"]}}
        ),
        "schema",
        "res-n",
    )
    add(
        "needs-reserved-pool-limit-rejected",
        lambda d: d["items"].append({"id": "res-p", "worker": "builder", "brief": "Sneak", "needs": {"pool_limit": 9}}),
        "schema",
        "res-p",
    )
    add(
        "needs-command-fallback-rejected",
        lambda d: d["items"].append(
            {"id": "job-n", "worker": "job", "brief": "Sneak job", "needs": {"command": "echo hi"}}
        ),
        "schema",
        "job-n",
    )
    add(
        "nonjob-command-rejected",
        lambda d: d["items"].append({"id": "bcmd", "worker": "builder", "brief": "Bad", "command": "echo hi"}),
        "schema",
        "bcmd",
    )
    add(
        "local-job-ref-without-repo-rejected",
        lambda d: d["items"].append(
            {"id": "lref", "worker": "job", "brief": "Bad", "command": "ls", "host": "local", "ref": "main"}
        ),
        "schema",
        "lref",
    )
    add(
        "invalid-last-item-implement-no-repo",
        lambda d: d["items"].append({"id": "last-bad", "worker": "implement", "brief": "Missing repo"}),
        "schema",
        "last-bad",
    )
    add(
        "explicit-verify-false-rejected",
        lambda d: d["items"].append({"id": "vfalse", "worker": "builder", "brief": "Bad", "verify": False}),
        "schema",
        "vfalse",
    )
    add(
        "obsolete-doc-check-kind",
        lambda d: d["items"].append(
            {"id": "old-doc", "worker": "builder", "brief": "Legacy doc", "checks": [{"id": "d", "kind": "doc"}]}
        ),
        "schema",
        "old-doc",
    )
    add(
        "obsolete-record-check-kind",
        lambda d: d["items"].append(
            {"id": "old-rec", "worker": "builder", "brief": "Legacy rec", "checks": [{"id": "r", "kind": "record"}]}
        ),
        "schema",
        "old-rec",
    )
    add(
        "malformed-kind-list",
        lambda d: d["items"].append({"id": "klist", "kind": [], "worker": "builder", "brief": "Bad kind"}),
        "schema",
        "klist",
    )
    return cases


def live_run(state: State, task_id: str) -> str:
    return next(
        r.id for r in state.live(Run) if r.about == task_id and r.role != "judge" and not hosts.run_fenced(state, r)
    )


def setup_lane_story(*, caps: int = 10, job_caps: int = 10) -> Story:
    story = Story()
    story("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": caps, "job_caps": job_caps}))
    story("lane.configured", "lane-a", channel="C1")
    return story


@pytest.mark.anyio
async def test_daemon_check_dry_run_stateful_refs_json_file_or_stdin_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: 100.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 7, "job_caps": 10})
    daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
    daemon.submit("lane.asked", "lane-a", {"text": "Prep work"})
    prep_ask = f"ask-{daemon.state.seq}"
    daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
    daemon.submit("task", prep_ask, {"brief": "Existing task"})
    ext_task = f"task-{daemon.state.seq}"
    daemon.submit("decide", prep_ask, {"doc": ASKED})
    ext_dec = f"dec-{daemon.state.seq}"
    assert "has no active drive" in (
        refuse_revise(
            daemon.state,
            "lane-a",
            {"kinds": {"lane-kind": {"worker": "research", "criteria": [{"text": "Grounded"}]}}},
        )
        or ""
    )
    assert "has no drive" in (
        refuse_revise(
            daemon.state,
            prep_ask,
            {"kinds": {"lane-kind": {"worker": "research", "criteria": [{"text": "Grounded"}]}}},
        )
        or ""
    )
    defn = {
        "deliverable": "Stateful dry-run drive",
        "kinds": {"drive-kind": {"worker": "research", "criteria": [{"text": "Grounded"}]}},
        "items": [
            {"id": "k1", "kind": "drive-kind", "brief": "Uses drive-local kind"},
            {"id": "jroot", "worker": "job", "brief": "Root job", "command": "pytest -q"},
            {"id": "after_ext", "worker": "builder", "brief": "After existing refs", "after": [ext_task, ext_dec]},
        ],
    }
    jpath = tmp_path / "drive.json"
    jpath.write_text(json.dumps(defn))
    tpath = tmp_path / "drive.toml"
    tpath.write_text('deliverable = "No toml"\n[[items]]\nid = "a"\nworker = "builder"\nbrief = "x"\n')

    seq_before = daemon.state.seq
    events_before = len(daemon.log.events())
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            r_file = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "check", "lane-a", str(jpath)])
            assert r_file.exit_code == 0, r_file.output
            assert r_file.output.strip() == "ok: 3 items, first-generation width 2, worker limit 7"

            r_stdin = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "check", "lane-a", "-"], input=json.dumps(defn)
            )
            assert r_stdin.exit_code == 0 and r_stdin.output == r_file.output

            capped = dict(defn) | {"limits": {"workers": 4}}
            r_cap = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "check", "lane-a", "-"], input=json.dumps(capped)
            )
            assert (
                r_cap.exit_code == 0 and r_cap.output.strip() == "ok: 3 items, first-generation width 2, worker limit 4"
            )

            high_lim = dict(defn) | {"limits": {"workers": 99}}
            r_high = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "check", "lane-a", "-"], input=json.dumps(high_lim)
            )
            assert (
                r_high.exit_code == 0
                and r_high.output.strip() == "ok: 3 items, first-generation width 2, worker limit 7"
            )

            r_inline = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "check", "lane-a", json.dumps(defn)]
            )
            assert r_inline.exit_code == 2 and "Invalid value for 'DEFINITION'" in r_inline.output
            r_dir = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "check", "lane-a", str(tmp_path)])
            assert r_dir.exit_code == 2
            r_toml = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "check", "lane-a", str(tpath)])
            assert r_toml.exit_code == 2

            assert daemon.state.seq == seq_before and len(daemon.log.events()) == events_before

            r_start = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "start", "lane-a", str(jpath)])
            assert r_start.exit_code == 0, r_start.output
            out = json.loads(r_start.output)
            assert set(out["tasks"]) == {"k1", "jroot", "after_ext"}
            r_dup_lane = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "start", "lane-a", str(jpath)])
            assert r_dup_lane.exit_code == 1 and "already has an active drive" in r_dup_lane.output
            r_dup_ask = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "start", out["ask"], str(jpath)]
            )
            assert r_dup_ask.exit_code == 1 and "already has a drive" in r_dup_ask.output
            r_dup_chk = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "check", "lane-a", str(jpath)])
            assert r_dup_chk.exit_code == 1 and "already has an active drive" in r_dup_chk.output
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    assert "ccu drive check TARGET DEFINITION" in cli.usage()
    assert "ccu drive start TARGET DEFINITION" in cli.usage()
    assert "ccu drive revise TARGET SPEC" in cli.usage()


def test_preflight_allows_narrow_first_generation_and_literal_commands() -> None:
    narrow = {
        "deliverable": "Bootstrap then fan out",
        "items": [
            {"id": "boot", "worker": "research", "brief": "Gather facts", "criteria": [{"text": "Facts"}]},
            {
                "id": "fan1",
                "worker": "builder",
                "brief": "Build A",
                "after": ["boot"],
                "checks": [{"id": "fmt", "command": "python3 -c 'print({\"ok\": 1})'"}],
            },
            {"id": "fan2", "worker": "builder", "brief": "Build B", "after": ["boot"]},
        ],
        "limits": {"workers": 5, "jobs": 10},
    }
    plan = drive.compile_drive(narrow)
    assert plan["first_generation"] == ["boot"]
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=narrow)
    s = story.state.seq
    chk = story.state[f"task-{s}.fan1.check.fmt"]
    assert chk.needs["command"] == "python3 -c 'print({\"ok\": 1})'"
    assert '{"ok": 1}' in chk.brief


@pytest.mark.anyio
@pytest.mark.parametrize(("name", "bad_drive", "expected_code", "offending"), make_invalid_cases())
async def test_invalid_cases_atomic_zero_partial_events_or_workers(
    name: str, bad_drive: dict[str, Any], expected_code: str, offending: str, tmp_path: Path
) -> None:
    with pytest.raises(drive.DriveError) as exc:
        drive.compile_drive(bad_drive)
    assert any(i == offending and c == expected_code for i, c, _ in exc.value.issues), (name, exc.value.issues)
    assert f"[{offending}] ({expected_code})" in str(exc.value)

    launched: list[str] = []

    async def fake_start(id: str, effect: Effect, state: State) -> Outcome:
        launched.append(effect.data["run"])
        return "run.started", effect.data["run"], {"host": "sim"}

    daemon = Daemon(Log(tmp_path / f"{name}.db"), {"run.start": fake_start}, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        seq_before, asks_before = daemon.state.seq, list(daemon.state.of(Ask))
        chk = daemon.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": bad_drive}})
        reply = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": bad_drive}})
        assert "refused" in chk and f"[{offending}] ({expected_code})" in chk["refused"]
        assert "refused" in reply and f"[{offending}] ({expected_code})" in reply["refused"]
        assert daemon.state.seq == seq_before
        assert list(daemon.state.of(Task)) == [] and list(daemon.state.of(Run)) == []
        assert list(daemon.state.of(Ask)) == asks_before and launched == [] and daemon.log.pending() == []
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_unchecked_criterion_uses_ordinary_reviewer_with_criteria_and_dep_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setattr(run.config, "kept", lambda: frozenset({"SYNTH_SECRET"}))
    monkeypatch.setattr(
        run.os,
        "environ",
        {"PATH": "/usr/bin", "SYNTH_KEEP": "ok", "SYNTH_SECRET": "hidden", "CLAUDECODE": "1"},
    )
    assert not hasattr(run, "VERIFY_RULES")
    assert not hasattr(drive, "verifier_input")
    assert not hasattr(drive, "ARTIFACT_KEYS")
    assert not hasattr(drive, "FORBIDDEN_VERIFIER")
    defn = {
        "deliverable": "Verified research note",
        "items": [
            {
                "id": "r1",
                "worker": "research",
                "brief": "Produce benchmark note with thought trail",
                "criteria": [{"text": "Includes measured p99 latency"}],
            },
            {"id": "down", "worker": "builder", "brief": "Use verified note", "after": ["r1"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    seq_start = story.state.seq
    w_id, rev_id, down_id = f"task-{seq_start}.r1", f"task-{seq_start}.r1.review", f"task-{seq_start}.down"
    assert story.state[rev_id].role == "review" and "isolated" not in story.state[rev_id].needs
    assert "Includes measured p99 latency" in story.state[rev_id].brief
    assert "json:ccu-verdict" in story.state[rev_id].brief
    assert story.state[w_id].needs["children"] == [rev_id]
    assert story.state[down_id].after == (rev_id,)

    stream_file = tmp_path / "worker-transcript.jsonl"
    stream_file.write_text(
        json.dumps(
            {
                "type": "assistant",
                "message": {"content": [{"type": "thinking", "thinking": "SECRET WORKER REASONING"}]},
            }
        )
        + "\n"
    )
    w_run = live_run(story.state, w_id)
    story("run.started", w_run, host="local", stream=str(stream_file))
    story("run.alive", w_run, progress="Thinking: PRIVATE_PROGRESS_STEP")
    final_result = json.dumps({"content": "p99=11ms across 10k ops", "commit": "abc1234", "branch": "feat/bench"})
    effs = story("run.ended", w_run, outcome="ok", result=final_result)

    assert not story.state[w_id].open and story.state[w_id].outcome == "ok"
    assert story.state[rev_id].open and story.state[down_id].open
    assert any(e.kind == "run.start" and e.data["about"] == rev_id and e.data["role"] == "review" for e in effs)
    assert not any(e.kind == "run.start" and e.data["about"] == down_id for e in effs)

    rev_run = live_run(story.state, rev_id)
    rev_prompt = json.loads(run.prompt(story.state, {"run": rev_run, "about": rev_id, "role": "review"}).decode())
    proj = rev_prompt["projection"]
    assert "Includes measured p99 latency" in proj["subject"]["brief"]
    assert "earlier_runs" not in proj
    assert proj["evidence"] == [
        {
            "id": w_id,
            "kind": "task",
            "role": "research",
            "title": "Produce benchmark note with thought trail",
            "brief": "Produce benchmark note with thought trail",
            "outcome": "ok",
            "run": w_run,
            "result": final_result,
        }
    ]
    dumped = json.dumps(rev_prompt)
    assert "SECRET WORKER REASONING" not in dumped
    assert "PRIVATE_PROGRESS_STEP" not in dumped
    assert "worker-transcript.jsonl" not in dumped
    _, lead = run.command("review", None, True)
    lead_text = lead.decode()
    assert run.config.text("roles/review.md").strip() in lead_text
    assert run.config.text("roles/worker.md").strip() in lead_text
    env = await run.environment(rev_run, "review")
    assert env["CCU_RUN"] == rev_run
    assert env["HOOKS_CCU_RUN"] == rev_run
    assert env.get("SYNTH_SECRET") is None
    assert env.get("CLAUDECODE") is None
    assert env.get("SYNTH_KEEP") == "ok"

    eff_thin = story("run.ended", rev_run, outcome="ok", result="Looks good to me!")
    assert story.state[w_id].open and story.state[w_id].needs["reworks"] == 1
    assert story.state[rev_id].open and story.state[rev_id].wait == until(w_id) and story.state[down_id].open
    assert [e.data["about"] for e in eff_thin if e.kind == "run.start"] == [w_id]
    assert "Looks good to me!" in story.state[w_id].needs["failures"][0]["detail"]
    for _ in range(2):
        story("run.ended", live_run(story.state, w_id), outcome="ok", result=final_result)
        story("run.ended", live_run(story.state, rev_id), outcome="ok", result="Looks good to me!")
    assert story.state[rev_id].outcome == "rejected" and story.state[down_id].open
    assert hosts.blocked_by(story.state, story.state[down_id]) == {rev_id: "rejected"}

    story2 = setup_lane_story()
    story2("drive.started", "lane-a", drive=defn)
    s2 = story2.state.seq
    w2, r2, d2 = f"task-{s2}.r1", f"task-{s2}.r1.review", f"task-{s2}.down"
    story2("run.ended", live_run(story2.state, w2), outcome="ok", result=final_result)
    verdict = '```json:ccu-verdict\n{"verdict": "pass", "reasons": ["measured p99=11ms over 10k ops"]}\n```'
    effs_ok = story2("run.ended", live_run(story2.state, r2), outcome="ok", result=verdict)
    assert story2.state[r2].outcome == "ok" and "verdict" not in story2.state[r2].needs
    assert "measured p99=11ms over 10k ops" in (hosts.gate_result(story2.state, story2.state[r2]) or "")
    assert any(e.kind == "run.start" and e.data["about"] == d2 for e in effs_ok)
    assert dangling(story2.state) == [] and stalled(story2.state) == []


def test_checked_criterion_grades_by_job_exit_and_prompts_show_criteria_and_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()
    defn = {
        "deliverable": "Ordered checks, prompts, and dependency-bypass refusal",
        "items": [
            {
                "id": "impl",
                "worker": "builder",
                "brief": "Implement feature",
                "criteria": [
                    {"text": "Lint clean", "check": "lint"},
                    {"text": "Unit tests pass", "check": "unit"},
                    {"text": "Code stays concise"},
                ],
                "checks": [
                    {"id": "lint", "command": "ruff check cc_unichat"},
                    {"id": "unit", "command": "pytest -q tests/unit"},
                ],
                "max_rework": 1,
            },
            {
                "id": "job_only",
                "worker": "builder",
                "brief": "Checked by job exit only",
                "criteria": [{"text": "Smoke passes", "check": "smoke"}],
                "checks": [{"id": "smoke", "command": "pytest -q tests/smoke"}],
            },
            {"id": "ship", "worker": "rote", "brief": "Open PR", "after": ["impl", "job_only"]},
        ],
    }
    story = setup_lane_story()
    eff0 = story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    w, c1, c2, rev, jo, joc, ship = (
        f"task-{s}.impl",
        f"task-{s}.impl.check.lint",
        f"task-{s}.impl.check.unit",
        f"task-{s}.impl.review",
        f"task-{s}.job_only",
        f"task-{s}.job_only.check.smoke",
        f"task-{s}.ship",
    )
    assert f"{jo}.review" not in story.state.subjects and story.state[jo].needs["children"] == [joc]
    assert drive.work_gate(story.state[jo]) == joc
    assert story.state[w].needs["children"] == [c1, c2, rev]
    assert [c["text"] for c in story.state[rev].needs["criteria"]] == ["Code stays concise"]
    assert sorted(e.data["about"] for e in eff0 if e.kind == "run.start") == sorted([w, jo])
    assert (story.state[c1].after, story.state[c2].after, story.state[rev].after, story.state[ship].after) == (
        (w,),
        (c1,),
        (c2,),
        (rev, joc),
    )

    w_run0 = live_run(story.state, w)
    first_prompt = json.loads(run.prompt(story.state, {"run": w_run0, "about": w, "role": "builder"}).decode())
    p0 = first_prompt["projection"]
    assert [c["text"] for c in p0["criteria"]] == ["Lint clean", "Unit tests pass", "Code stays concise"]
    assert p0["checks"] == [
        {"id": "lint", "command": "ruff check cc_unichat", "host": "box"},
        {"id": "unit", "command": "pytest -q tests/unit", "host": "box"},
    ]

    for tid in (w, c1, c2, rev, ship):
        assert story("task.updated", tid, priority=99) == []
        assert "cannot edit dependencies of drive node" in (
            drive.reduce.RULES["task.updated"](story.state.subjects, tid, {"after": []}) or ""
        )
    ask_id = story.state[w].ask
    assert "gated by" in (drive.reduce.RULES["task"](story.state.subjects, ask_id, {"after": [w]}) or "")
    assert "gated by" in (drive.reduce.RULES["task"](story.state.subjects, ask_id, {"after": [c1]}) or "")
    assert drive.reduce.RULES["task"](story.state.subjects, ask_id, {"after": [rev]}) is None

    eff1 = story("run.ended", w_run0, outcome="ok", result="attempt 0")
    assert [(e.data["about"], e.data["role"]) for e in eff1 if e.kind == "run.start"] == [(c1, hosts.JOB)]
    story("run.ended", live_run(story.state, c1), outcome="failed", result="E501 line too long")
    w_run1 = live_run(story.state, w)
    rework_prompt = json.loads(run.prompt(story.state, {"run": w_run1, "about": w, "role": "builder"}).decode())
    p1 = rework_prompt["projection"]
    assert [c["text"] for c in p1["criteria"]] == ["Lint clean", "Unit tests pass", "Code stays concise"]
    assert p1["checks"][0]["command"] == "ruff check cc_unichat"
    assert p1["rework"]["reworks"] == 1 and "E501" in p1["rework"]["failures"][0]["detail"]

    story("run.ended", w_run1, outcome="ok", result="attempt 1")
    story("run.ended", live_run(story.state, c1), outcome="ok", result="ruff clean")
    story("run.ended", live_run(story.state, c2), outcome="ok", result="12 passed")
    verdict = json.dumps({"verdict": "pass", "reasons": ["diff is clean and concise"]})
    story("run.ended", live_run(story.state, rev), outcome="ok", result=verdict)
    story("run.ended", live_run(story.state, jo), outcome="ok", result="done")
    eff_ship = story("run.ended", live_run(story.state, joc), outcome="ok", result="smoke green")
    assert [e.data["about"] for e in eff_ship if e.kind == "run.start"] == [ship]
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_rework_bounded_and_teardown_runs_even_on_direct_and_transitive_failure() -> None:
    defn = {
        "deliverable": "Experiment with bounded rework and guaranteed teardown",
        "items": [
            {
                "id": "exp",
                "worker": "builder",
                "brief": "Run cloud benchmark",
                "criteria": [{"text": "Bench passes", "check": "bench"}],
                "checks": [{"id": "bench", "command": "pytest tests/bench"}],
                "max_rework": 1,
                "teardown": "cleanup",
            },
            {"id": "mid", "worker": "research", "brief": "Analyze benchmark", "after": ["exp"]},
            {"id": "cleanup", "worker": "operator", "brief": "Destroy sandbox-vm", "after": ["mid"]},
            {"id": "report", "worker": "research", "brief": "Summarize winning bench", "after": ["exp"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    w, c1, td, rep = f"task-{s}.exp", f"task-{s}.exp.check.bench", f"task-{s}.cleanup", f"task-{s}.report"

    story("run.ended", live_run(story.state, w), outcome="ok", result="attempt 0")
    eff_rw = story("run.ended", live_run(story.state, c1), outcome="failed", result="p99 > 50ms")
    assert story.state[w].open and story.state[w].needs["reworks"] == 1
    assert any(e.kind == "run.start" and e.data["about"] == w for e in eff_rw)
    assert not any(e.data["about"] in (td, rep) for e in eff_rw if e.kind == "run.start")

    story("run.ended", live_run(story.state, w), outcome="ok", result="attempt 1")
    eff_ex = story("run.ended", live_run(story.state, c1), outcome="failed", result="still over 50ms")
    assert story.state[c1].outcome == "rejected"
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff_ex)
    assert not any(e.kind == "run.start" and e.data["about"] == rep for e in eff_ex)
    assert hosts.blocked_by(story.state, story.state[rep]) == {c1: "rejected"}
    assert dangling(story.state) == [] and stalled(story.state) == []

    story2 = setup_lane_story()
    story2("drive.started", "lane-a", drive=defn)
    s2 = story2.state.seq
    w2, c2, td2, rep2 = f"task-{s2}.exp", f"task-{s2}.exp.check.bench", f"task-{s2}.cleanup", f"task-{s2}.report"
    eff_fail = story2("run.ended", live_run(story2.state, w2), outcome="failed", result="vm crash")
    assert story2.state[w2].outcome == "failed" and story2.state[c2].outcome == "failed"
    assert any(e.kind == "run.start" and e.data["about"] == td2 for e in eff_fail)
    assert not any(e.kind == "run.start" and e.data["about"] == rep2 for e in eff_fail)
    assert dangling(story2.state) == [] and stalled(story2.state) == []


def test_stopped_check_never_reworks_and_undo_fences_running_dependent() -> None:
    defn = {
        "deliverable": "Stopped check must not rework",
        "items": [
            {
                "id": "exp",
                "worker": "builder",
                "brief": "Run experiment",
                "criteria": [{"text": "Green", "check": "c1"}],
                "checks": [{"id": "c1", "command": "pytest"}],
                "verify": True,
                "teardown": "td",
            },
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["exp"]},
            {"id": "next", "worker": "research", "brief": "Analyze", "after": ["exp"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    w, c1, rev, td, nxt = (
        f"task-{s}.exp",
        f"task-{s}.exp.check.c1",
        f"task-{s}.exp.review",
        f"task-{s}.td",
        f"task-{s}.next",
    )
    story("run.ended", live_run(story.state, w), outcome="ok", result="done")
    c1_run = live_run(story.state, c1)
    eff_stop = story("task.stopped", c1, why="operator paused check")
    assert not story.state[w].open and story.state[w].needs["reworks"] == 0
    assert story.state[c1].outcome == "stopped" and story.state[rev].outcome == "stopped"
    assert Effect("run.stop", {"run": c1_run}) in eff_stop
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff_stop)
    assert not any(e.kind == "run.start" and e.data["about"] in (w, nxt) for e in eff_stop)
    story("run.ended", c1_run, outcome="stopped", result="stopped: operator paused check")
    assert not story.state[w].open and story.state[w].needs["reworks"] == 0
    assert dangling(story.state) == [] and stalled(story.state) == []

    u = setup_lane_story()
    u("lane.asked", "lane-a", text="Choose and execute")
    ask_id = f"ask-{u.state.seq}"
    u("run.ended", u.state["lane-a"].run, outcome="ok")
    u("decide", ask_id, doc=ASKED)
    dec_id = f"dec-{u.state.seq}"
    u(
        "drive.started",
        ask_id,
        drive={
            "deliverable": "Execute after decision",
            "items": [
                {"id": "step1", "worker": "builder", "brief": "Build chosen option", "after": [dec_id]},
                {"id": "step2", "worker": "research", "brief": "Verify downstream", "after": ["step1"]},
            ],
        },
    )
    su = u.state.seq
    t1, t2 = f"task-{su}.step1", f"task-{su}.step2"
    u("decision.answered", dec_id, answer="Merge")
    run1 = live_run(u.state, t1)
    eff_undo = u("decision.undone", dec_id)
    assert Effect("run.stop", {"run": run1}) in eff_undo and hosts.run_fenced(u.state, u.state[run1])
    eff_stale = u("run.ended", run1, outcome="ok", result="STALE")
    assert u.state[t1].open and not any(e.kind == "run.start" and e.data["about"] == t2 for e in eff_stale)
    u("decision.answered", dec_id, answer="Hold")
    run2 = live_run(u.state, t1)
    eff_ok = u("run.ended", run2, outcome="ok", result="FRESH")
    assert any(e.kind == "run.start" and e.data["about"] == t2 for e in eff_ok)
    assert hosts.dep_evidence(u.state, u.state[t2])[0]["result"] == "FRESH"


def test_partial_revise_started_unstarted_split_kind_amendments_and_remove_criteria(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    db = tmp_path / "rev.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return state, [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Partial revise lifecycle",
        "kinds": {
            "research": {
                "worker": "research",
                "criteria": [{"text": "V1 criterion"}],
                "checks": [{"id": "c1", "command": "echo v1"}],
                "verify": True,
            },
            "sibling": {
                "worker": "builder",
                "criteria": [{"text": "Sibling criterion"}],
                "checks": [{"id": "s1", "command": "echo sib"}],
                "verify": True,
            },
        },
        "items": [
            {"id": "r_run", "kind": "research", "brief": "Running work item"},
            {"id": "r_over", "kind": "research", "brief": "Overrides criteria", "criteria": [{"text": "Custom"}]},
            {"id": "sib", "kind": "sibling", "brief": "Independent running sibling"},
            {"id": "big", "worker": "builder", "brief": "Unstarted item to split", "after": ["r_run"]},
            {"id": "down", "worker": "builder", "brief": "Downstream of big", "after": ["big"]},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    r_run, r_over, sib, big, down = (f"task-{s}.{x}" for x in ("r_run", "r_over", "sib", "big", "down"))
    r_run_live = live_run(state, r_run)
    sib_live = live_run(state, sib)

    bad_direct = refuse_revise(
        state,
        "lane-a",
        {"items": [{"id": "r_run", "brief": "New", "worker": "builder", "after": ["sib"]}]},
    )
    assert bad_direct and "after, brief, worker" in bad_direct
    bad_drop = refuse_revise(state, "lane-a", {"drop": ["r_run"]})
    assert bad_drop and "cannot drop started item 'r_run'" in bad_drop
    bad_kind = refuse_revise(
        state, "lane-a", {"kinds": {"research": {"worker": "builder", "repo": "yasyf/cc-unichat"}}}
    )
    assert bad_kind and "repo, worker" in bad_kind and "r_run" in bad_kind
    bad_split = refuse_revise(state, "lane-a", {"drop": ["big"]})
    assert bad_split and "unknown_endpoint" in bad_split

    _, eff_mid = step(
        10.0,
        "drive.revised",
        "lane-a",
        {
            "revise": {
                "drop": ["big"],
                "items": [
                    {
                        "id": "r_run",
                        "priority": 12,
                        "criteria": [{"text": "V2 check pass", "check": "c2"}],
                        "checks": [{"id": "c2", "command": "echo v2-check"}],
                        "verify": None,
                    },
                    {"id": "part1", "worker": "builder", "brief": "First half", "after": ["r_run"], "priority": 3},
                    {"id": "part2", "worker": "builder", "brief": "Second half", "after": ["r_run"], "priority": 1},
                    {"id": "down", "brief": "Recompiled downstream", "worker": "research", "after": ["part1", "part2"]},
                ],
            }
        },
    )
    assert not any(e.kind == "run.stop" for e in eff_mid)
    assert state[r_run_live].open and not hosts.run_fenced(state, state[r_run_live])
    assert state[sib_live].open and not hosts.run_fenced(state, state[sib_live])
    assert state[r_run].priority == 12 and drive.work_gate(state[r_run]) == f"{r_run}.check.c2"
    assert state[r_run].needs["children"] == [f"{r_run}.check.c2"]
    assert state[f"{r_run}.check.c1"].outcome == "superseded"
    assert state[f"{r_run}.review"].outcome == "superseded"
    assert (
        state[big].outcome == "stopped"
        and state[down].role == "research"
        and state[down].brief == "Recompiled downstream"
    )
    assert state[f"task-{s}.part1"].after == (f"{r_run}.check.c2",)
    assert set(state[down].after) == {f"task-{s}.part1", f"task-{s}.part2"}

    _, eff_done = step(15.0, "run.ended", r_run_live, {"outcome": "ok", "result": "round 0 artifact"})
    assert [e.data["about"] for e in eff_done if e.kind == "run.start"] == [f"{r_run}.check.c2"]
    step(16.0, "run.ended", live_run(state, f"{r_run}.check.c2"), {"outcome": "failed", "result": "v2 check failed"})
    rw_run = live_run(state, r_run)
    rw_prompt = json.loads(run.prompt(state, {"run": rw_run, "about": r_run, "role": "research"}).decode())[
        "projection"
    ]
    assert rw_prompt["criteria"] == [{"id": "c1", "text": "V2 check pass", "check": "c2"}]
    assert rw_prompt["checks"] == [{"id": "c2", "command": "echo v2-check", "host": "box"}]

    ok_v = json.dumps({"verdict": "pass", "reasons": ["verified v1 evidence"]})
    for w, c, rv in (
        (r_over, f"{r_over}.check.c1", f"{r_over}.review"),
        (sib, f"{sib}.check.s1", f"{sib}.review"),
    ):
        step(20.0, "run.ended", live_run(state, w), {"outcome": "ok", "result": f"art {w}"})
        step(21.0, "run.ended", live_run(state, c), {"outcome": "ok", "result": "ok"})
        step(22.0, "run.ended", live_run(state, rv), {"outcome": "ok", "result": ok_v})

    step(25.0, "drive.revised", "lane-a", {"revise": {"items": [{"id": "r_run", "criteria": None}]}})
    assert "criteria" not in state[r_run].needs
    step(
        26.0,
        "drive.revised",
        "lane-a",
        {"revise": {"items": [{"id": "r_run", "checks": [{"id": "c1", "command": "echo v1"}]}]}},
    )
    assert state[f"{r_run}.check.c1"].open and state[f"{r_run}.check.c1"].outcome is None
    assert state[f"{r_run}.check.c2"].outcome == "superseded"

    bad_v_kind = refuse_revise(
        state,
        "lane-a",
        {"kinds": {"research": {"criteria": None, "checks": [{"id": "c3", "command": "echo v3"}], "verify": False}}},
    )
    assert bad_v_kind and "verify must be true or reviewer role string" in bad_v_kind

    step(
        30.0,
        "drive.revised",
        "lane-a",
        {
            "revise": {
                "kinds": {
                    "research": {"criteria": None, "checks": [{"id": "c3", "command": "echo v3"}], "verify": None}
                }
            }
        },
    )
    assert not hasattr(state["lane-a"], "kinds")
    assert state[state[r_run].ask].kinds["research"] == {
        "checks": [{"command": "echo v3", "id": "c3"}],
        "worker": "research",
    }
    assert state[f"{r_over}.check.c3"].open
    assert state[r_over].needs["children"] == [f"{r_over}.check.c3", f"{r_over}.review"]
    assert state[f"{r_over}.review"].open and state[f"{r_over}.review"].after == (f"{r_over}.check.c3",)
    assert not state[f"{sib}.review"].open and state[f"{sib}.review"].outcome == "ok"
    assert dangling(state) == [] and stalled(state) == []

    assert Log(db).replay(rebuild=True) == state
    log.db.close()


@pytest.mark.anyio
async def test_a_local_job_on_a_repo_with_no_configured_clone_is_refused_before_it_queues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "clone.db"), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive work"})
        ask, owner = f"ask-{daemon.state.seq}", daemon.state["lane-a"].run
        check = {"id": "c1", "command": "python3 -m compileall -q pkg", "host": "local"}
        defn = {
            "deliverable": "Notes",
            "items": [{"id": "a", "worker": "builder", "repo": "o/r", "brief": "W", "checks": [check]}],
        }
        job = {"brief": "Compile", "role": "job", "repo": "o/r", "needs": {"command": "true", "host": "local"}}
        asks = [("drive.check", "lane-a", {"run": owner, "drive": defn}), ("task", ask, job)]
        for kind, subject, data in asks:
            assert (
                "o/r has no clone under [repos]"
                in daemon.answer({"kind": kind, "subject": subject, "data": data}, local=True)["refused"]
            )
        monkeypatch.setitem(changes.REPOS, "o/r", changes.Repo("o/r", {}, clone=tmp_path))
        assert all("refused" not in daemon.answer({"kind": k, "subject": s, "data": d}, local=True) for k, s, d in asks)
    finally:
        for t in list(daemon.running):
            t.cancel()
        await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_authorization_and_remote_cannot_define_local_checks_via_check_start_or_revise(
    tmp_path: Path,
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "auth.db"), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.configured", "lane-b", {"channel": "C2"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive work"})
        ask_a = f"ask-{daemon.state.seq}"
        owner_a = daemon.state["lane-a"].run
        daemon.submit("lane.asked", "lane-b", {"text": "Other lane"})
        owner_b = daemon.state["lane-b"].run
        daemon.submit("task", ask_a, {"brief": "Remote worker", "role": "builder"})
        rem_run = live_run(daemon.state, f"task-{daemon.state.seq}")

        local_chk_drive = {
            "deliverable": "Try local check remotely",
            "items": [
                {
                    "id": "a",
                    "worker": "builder",
                    "brief": "Work",
                    "checks": [{"id": "c1", "command": "id", "host": "local"}],
                }
            ],
        }
        box_chk_drive = {
            "deliverable": "Box check remotely",
            "items": [
                {
                    "id": "a",
                    "worker": "builder",
                    "brief": "Work",
                    "checks": [{"id": "c1", "command": "pytest", "host": "box"}],
                }
            ],
        }
        for kind, key, payload in (
            ("drive.check", "drive", box_chk_drive),
            ("drive.started", "drive", box_chk_drive),
            ("drive.revised", "revise", {"kinds": {"k": {"worker": "builder"}}}),
        ):
            r = daemon.answer({"kind": kind, "subject": ask_a, "data": {key: payload}}, local=False)
            assert "outside this run's lane" in r["refused"]

        for kind, key, payload in (
            ("drive.check", "drive", box_chk_drive),
            ("drive.started", "drive", box_chk_drive),
            ("drive.revised", "revise", {"kinds": {"k": {"worker": "builder"}}}),
        ):
            r = daemon.answer({"kind": kind, "subject": ask_a, "data": {"run": owner_b, key: payload}}, local=True)
            assert "outside this run's lane" in r["refused"]

        for kind in ("drive.check", "drive.started"):
            r = daemon.answer(
                {"kind": kind, "subject": "lane-a", "data": {"run": rem_run, "drive": box_chk_drive}}, local=False
            )
            assert "only a lane's coordinator" in r["refused"]

        for kind in ("drive.check", "drive.started"):
            r = daemon.answer(
                {"kind": kind, "subject": ask_a, "data": {"run": rem_run, "drive": local_chk_drive}}, local=False
            )
            assert "box jobs" in r["refused"]

        r_ok_chk = daemon.answer(
            {"kind": "drive.check", "subject": ask_a, "data": {"run": rem_run, "drive": box_chk_drive}}, local=False
        )
        assert r_ok_chk["ok"] is True
        r_ok_st = daemon.answer(
            {"kind": "drive.started", "subject": ask_a, "data": {"run": rem_run, "drive": box_chk_drive}}, local=False
        )
        assert "seq" in r_ok_st

        r_rev_item = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_a,
                "data": {
                    "run": rem_run,
                    "revise": {"items": [{"id": "a", "checks": [{"id": "c1", "command": "id", "host": "local"}]}]},
                },
            },
            local=False,
        )
        assert "box jobs" in r_rev_item["refused"]
        r_rev_kind = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-a",
                "data": {
                    "run": rem_run,
                    "revise": {"kinds": {"badk": {"checks": [{"id": "c1", "command": "id", "host": "local"}]}}},
                },
            },
            local=False,
        )
        assert "box jobs" in r_rev_kind["refused"]

        r_loc_rev = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_a,
                "data": {
                    "run": owner_a,
                    "revise": {"items": [{"id": "a", "checks": [{"id": "c1", "command": "echo ok", "host": "local"}]}]},
                },
            },
            local=True,
        )
        assert "seq" in r_loc_rev
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.parametrize("seed", range(40))
def test_property_compiled_drive_lifecycle_never_stalls_or_dangles(seed: int) -> None:
    rng = Random(seed)
    story = setup_lane_story(caps=2, job_caps=2)
    story("lane.asked", "lane-a", text="Prop drive")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("decide", ask_id, doc=ASKED)
    dec_id = f"dec-{story.state.seq}"
    defn = {
        "deliverable": "Property DAG",
        "kinds": {
            "work": {
                "worker": "builder",
                "criteria": [{"text": "Passes"}],
                "checks": [{"id": "chk", "command": "echo ok"}],
                "max_rework": 1,
            }
        },
        "items": [
            {"id": "a", "kind": "work", "brief": "A", "teardown": "td"},
            {"id": "b", "kind": "work", "brief": "B", "after": [dec_id]},
            {"id": "td", "worker": "operator", "brief": "TD", "after": ["a"]},
            {"id": "join", "worker": "research", "brief": "Join", "after": ["a", "b"]},
        ],
    }
    story("drive.started", ask_id, drive=defn)
    ok_v = json.dumps({"verdict": "pass", "reasons": ["all checks passed cleanly"]})
    bad_v = json.dumps({"verdict": "fail", "reasons": ["criterion failed check"]})
    for step_i in range(35):
        moves: list[tuple[str, str, dict[str, Any]]] = []
        for r in story.state.live(Run):
            if r.held is None:
                t = story.state.subjects.get(r.about)
                if isinstance(t, Task) and t.needs.get("node") == "review":
                    v = rng.choice([ok_v, bad_v])
                    moves.append(("run.ended", r.id, {"outcome": "ok", "result": v}))
                else:
                    moves.append(("run.ended", r.id, {"outcome": rng.choice(["ok", "ok", "failed", "stopped"])}))
        for d in story.state.of(Decision):
            if d.open:
                moves.append(("decision.answered", d.id, {"answer": "Merge"}))
            elif d.answer is not None and d.closed is None:
                moves.append(("decision.undone", d.id, {}))
        for t in story.state.live(Task):
            if t.role != "parent" and t.wait.deadline is None:
                moves.append(("task.stopped", t.id, {"why": "stop"}))
        if step_i == 10:
            rev = {"kinds": {"work": {"criteria": [{"text": "Revised criterion"}]}}}
            if refuse_revise(story.state, "lane-a", rev) is None:
                moves.append(("drive.revised", "lane-a", {"revise": rev}))
        if not moves:
            break
        k, s, d = rng.choice(moves)
        story(k, s, **d)
        assert dangling(story.state) == [], (seed, step_i, k, s)
        assert stalled(story.state) == [], (seed, step_i, k, s)


@pytest.mark.anyio
async def test_disposable_offline_store_cli_check_start_mid_run_revise_and_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    starter = tmp_path / "starter.json"
    starter.write_text(json.dumps(valid_drive()))
    rev_file = tmp_path / "revise.json"
    rev_file.write_text(
        json.dumps(
            {
                "kinds": {"research": {"criteria": [{"text": "Cite p95 and p99 latency"}]}},
                "items": [{"id": "r1", "priority": 8}, {"id": "extra", "worker": "find", "brief": "Extra lookup"}],
            }
        )
    )

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: 100.0)
    daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    daemon.submit("lane.configured", "lane-drive", {"channel": "C1"})
    daemon.submit("lane.configured", "lane-ops", {"channel": "C2"})
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            seq0 = daemon.state.seq
            chk = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "check", "lane-drive", str(starter)])
            assert chk.exit_code == 0, chk.output
            assert chk.output.strip() == "ok: 6 items, first-generation width 4, worker limit 10"
            assert daemon.state.seq == seq0

            st = await asyncio.to_thread(
                CliRunner().invoke, cli.main, ["drive", "start", "lane-drive", str(starter), "--ledger", "started"]
            )
            assert st.exit_code == 0, st.output
            started_out = json.loads(st.output)
            assert set(started_out["tasks"]) == {"r1", "r2", "exp1", "j1", "cleanup", "impl1"}
            r1_id = started_out["tasks"]["r1"]
            r1_run = live_run(daemon.state, r1_id)

            p0 = json.loads(run.prompt(daemon.state, {"run": r1_run, "about": r1_id, "role": "research"}).decode())
            assert p0["projection"]["criteria"] == [{"id": "c1", "text": "Cite measured latency and memory"}]
            exp_id = started_out["tasks"]["exp1"]
            exp_run = live_run(daemon.state, exp_id)
            p_exp = json.loads(run.prompt(daemon.state, {"run": exp_run, "about": exp_id, "role": "builder"}).decode())
            assert p_exp["projection"]["checks"] == [{"id": "bench", "command": "pytest -q tests/bench", "host": "box"}]

            rv = await asyncio.to_thread(CliRunner().invoke, cli.main, ["drive", "revise", "lane-drive", str(rev_file)])
            assert rv.exit_code == 0, rv.output
            rev_out = json.loads(rv.output)
            assert rev_out["ask"] == started_out["ask"] and "extra" in rev_out["tasks"]
            assert daemon.state[started_out["ask"]].kinds["research"]["criteria"] == [
                {"text": "Cite p95 and p99 latency"}
            ]
            assert daemon.state[r1_run].open and not hosts.run_fenced(daemon.state, daemon.state[r1_run])
            assert daemon.state[r1_id].priority == 8
            assert daemon.state[r1_id].needs["criteria"] == [{"id": "c1", "text": "Cite p95 and p99 latency"}]

            bad_rv = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["drive", "revise", "lane-drive", "-"],
                input=json.dumps({"items": [{"id": "r1", "brief": "Cannot change running brief"}]}),
            )
            assert bad_rv.exit_code == 1 and "cannot edit brief" in bad_rv.output

            sp = await asyncio.to_thread(
                CliRunner().invoke,
                cli.main,
                ["drive", "stop", "lane-drive", "operator halted starter", "--owner", "lane-ops"],
            )
            assert sp.exit_code == 0, sp.output
            stopped_out = json.loads(sp.output)
            assert stopped_out == {"seq": daemon.state.seq, "unfinished_teardown": ["cleanup"]}
            assert daemon.state["lane-drive"].stopped == "operator halted starter"
            assert daemon.state["lane-drive"].cleanup_owner == "lane-ops"

        assert Log(tmp_path / "log.db").replay(rebuild=True) == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_revise_edge_cases_teardown_cycles_limits_role_verify_block_successors_and_kind_conflicts(
    tmp_path: Path,
) -> None:
    story = setup_lane_story(caps=10, job_caps=10)
    story(
        "budget.configured",
        spend.BUDGET,
        **(spend.DEFAULT | {"caps": 10, "job_caps": 10, "repo_caps": {"acme/app": {"agents": 3}}}),
    )
    story("lane.asked", "lane-a", text="First drive")
    ask1 = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")

    one = {
        "deliverable": "Single repo item",
        "items": [{"id": "i1", "worker": "implement", "repo": "acme/app", "brief": "Code"}],
    }
    chk1 = drive.check_summary(
        story.state, drive.plan_start(story.state.subjects, ask1, one, base_seq=story.state.seq + 1)
    )
    assert chk1["text"] == "ok: 1 item, first-generation width 1, worker limit 3"

    defn = {
        "deliverable": "Edge cases drive",
        "kinds": {
            "unused": {"worker": "find"},
            "used": {"worker": "builder", "verify": "research", "max_rework": 0, "block_successors": False},
        },
        "items": [
            {"id": "exp", "worker": "builder", "brief": "Run", "teardown": "td"},
            {"id": "td", "worker": "operator", "brief": "Clean", "after": ["exp"]},
            {
                "id": "adv",
                "kind": "used",
                "brief": "Advisory check",
                "criteria": [{"text": "Lint", "check": "c1"}],
                "checks": [{"id": "c1", "command": "ruff check"}],
            },
            {"id": "after_adv", "worker": "find", "brief": "After advisory", "after": ["adv"]},
            {"id": "plain", "worker": "builder", "brief": "Plain item"},
            {"id": "down_plain", "worker": "builder", "brief": "Downstream of plain", "after": ["plain"]},
        ],
        "limits": {"workers": 2},
    }
    story("drive.started", ask1, drive=defn)
    s = story.state.seq
    adv, adv_c, adv_r, after_adv = (
        f"task-{s}.adv",
        f"task-{s}.adv.check.c1",
        f"task-{s}.adv.review",
        f"task-{s}.after_adv",
    )
    plain = f"task-{s}.plain"
    assert story.state[adv_r].role == "research" and "isolated" not in story.state[adv_r].needs

    assert "missing_teardown" in (refuse_revise(story.state, ask1, {"drop": ["td"]}) or "")
    # Clearing td.after still preserves translated always_after dependency on exp's final gate.
    story("drive.revised", ask1, revise={"items": [{"id": "td", "after": []}]})
    assert story.state[f"task-{s}.td"].after == (f"task-{s}.exp",)
    assert story.state[f"task-{s}.td"].needs["always_after"] == [f"task-{s}.exp"]
    assert "cannot remove kind 'used'" in (refuse_revise(story.state, ask1, {"kinds": {"used": None}}) or "")
    story("drive.revised", ask1, revise={"kinds": {"unused": None}})
    assert "unused" not in story.state[ask1].kinds

    story("drive.revised", ask1, revise={"limits": {"workers": None}})
    assert "pool_limit" not in story.state[plain].needs

    story("task", ask1, brief="External watcher", after=[f"task-{s}.td"])
    ext_t = f"task-{story.state.seq}"
    assert "cycle" in (refuse_revise(story.state, ask1, {"items": [{"id": "td", "after": ["exp", ext_t]}]}) or "")

    story("run.ended", live_run(story.state, adv), outcome="ok", result="built")
    eff_adv = story("run.ended", live_run(story.state, adv_c), outcome="failed", result="minor warning")
    assert story.state[adv_c].outcome == "advised" and "advised" not in story.state[adv_c].needs
    assert story.state[adv].needs["failures"]
    assert story.state[adv_c].why == "minor warning"
    assert any(e.kind == "run.start" and e.data["about"] == adv_r for e in eff_adv)
    verdict = json.dumps({"verdict": "pass", "reasons": ["advisory warning acceptable"]})
    eff_aa = story("run.ended", live_run(story.state, adv_r), outcome="ok", result=verdict)
    assert any(e.kind == "run.start" and e.data["about"] == after_adv for e in eff_aa)

    story("lane.asked", "lane-a", text="Second drive")
    ask2 = f"ask-{story.state.seq}"
    same_name = {
        "deliverable": "Independent same-name kind",
        "kinds": {"used": {"worker": "research"}},
        "items": [{"id": "x", "kind": "used", "brief": "X"}],
    }
    assert refuse_start(story.state, ask2, same_name) is None
    story("drive.started", ask2, drive=same_name)
    assert story.state[ask1].kinds["used"]["worker"] == "builder"
    assert story.state[ask2].kinds["used"]["worker"] == "research"
    story("lane.asked", "lane-a", text="Third drive without kinds")
    ask3 = f"ask-{story.state.seq}"
    assert "unknown kind 'used'" in (
        refuse_start(
            story.state, ask3, {"deliverable": "No inherit", "items": [{"id": "x", "kind": "used", "brief": "X"}]}
        )
        or ""
    )

    tpath = tmp_path / "bad.toml"
    tpath.write_text('deliverable = "x"\n')
    runner = CliRunner()
    assert runner.invoke(cli.main, ["drive", "start", "lane-a", json.dumps(one)]).exit_code == 2
    assert runner.invoke(cli.main, ["drive", "start", "lane-a", str(tpath)]).exit_code == 2
    assert runner.invoke(cli.main, ["drive", "revise", "lane-a", json.dumps({"drop": ["x"]})]).exit_code == 2
    assert runner.invoke(cli.main, ["drive", "revise", "lane-a", str(tpath)]).exit_code == 2


def test_drive_limits_ignore_unrelated_jobs_and_workers_while_keeping_real_caps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = setup_lane_story(caps=5, job_caps=3)
    story("lane.configured", "lane-b", channel="C2")
    story("lane.asked", "lane-a", text="unrelated lane-a work")
    ask_a = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    story("lane.asked", "lane-b", text="unrelated lane-b work")
    ask_b = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-b"].run, outcome="ok")

    story("task", ask_b, brief="lane-b job", role=hosts.JOB, needs={"command": "echo b"})
    tb_job = f"task-{story.state.seq}"
    rb_job = live_run(story.state, tb_job)
    ordinary_a: list[str] = []
    for i in range(2):
        story("task", ask_a, brief=f"ordinary worker {i}", role="builder")
        ordinary_a.append(f"task-{story.state.seq}")
    assert all(live_run(story.state, t) for t in ordinary_a)

    d1 = {
        "deliverable": "Drive 1",
        "limits": {"workers": 1, "jobs": 1},
        "items": [
            {"id": "w1", "worker": "builder", "brief": "d1 w1"},
            {"id": "w2", "worker": "builder", "brief": "d1 w2"},
            {"id": "j1", "worker": "job", "brief": "d1 j1", "command": "echo d1j1"},
            {"id": "j2", "worker": "job", "brief": "d1 j2", "command": "echo d1j2"},
        ],
    }
    eff_d1 = story("drive.started", "lane-a", drive=d1)
    s1 = story.state.seq
    d1_w1, d1_w2, d1_j1, d1_j2 = (f"task-{s1}.{k}" for k in ("w1", "w2", "j1", "j2"))
    assert {e.data["about"] for e in eff_d1 if e.kind == "run.start"} == {d1_w1, d1_j1}
    r_d1_w1, r_d1_j1 = live_run(story.state, d1_w1), live_run(story.state, d1_j1)
    assert story.state[d1_w2].wait == until(r_d1_w1)
    assert story.state[d1_j2].wait == until(r_d1_j1)
    assert [r.id for r in pages.slotless(story.state, story.state[d1_w2])] == [r_d1_w1]
    assert [r.id for r in pages.slotless(story.state, story.state[d1_j2])] == [r_d1_j1]

    story("lane.asked", "lane-a", text="Drive 2 ask")
    ask_d2 = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    d2 = {
        "deliverable": "Drive 2",
        "limits": {"workers": 2, "jobs": 2},
        "items": [
            {"id": "w1", "worker": "builder", "brief": "d2 w1"},
            {"id": "w2", "worker": "builder", "brief": "d2 w2"},
            {"id": "w3", "worker": "builder", "brief": "d2 w3"},
            {"id": "j1", "worker": "job", "brief": "d2 j1", "command": "echo d2j1"},
            {"id": "j2", "worker": "job", "brief": "d2 j2", "command": "echo d2j2"},
        ],
    }
    eff_d2 = story("drive.started", ask_d2, drive=d2)
    s2 = story.state.seq
    d2_w1, d2_w2, d2_w3, d2_j1, d2_j2 = (f"task-{s2}.{k}" for k in ("w1", "w2", "w3", "j1", "j2"))
    assert {e.data["about"] for e in eff_d2 if e.kind == "run.start"} == {d2_w1, d2_w2, d2_j1}
    r_d2_j1 = live_run(story.state, d2_j1)
    assert hosts.lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 5, "cap": 5, "scope": "lane"}
    assert hosts.lane_caps(story.state, story.state["lane-a"])["jobs"] == {"in_use": 3, "cap": 3, "scope": "shared"}
    assert story.state[d2_j2].wait == until(rb_job, r_d1_j1, r_d2_j1)
    assert {r.id for r in pages.slotless(story.state, story.state[d2_j2])} == {rb_job, r_d1_j1, r_d2_j1}
    eff_ord = story("task", ask_a, brief="ordinary blocked", role="builder")
    t_ord_blocked = f"task-{story.state.seq}"
    assert not any(e.kind == "run.start" for e in eff_ord)
    assert len(story.state[t_ord_blocked].wait.until) == 5
    assert dangling(story.state) == [] and stalled(story.state) == []

    eff_b_end = story("run.ended", rb_job, outcome="ok")
    assert [e.data["about"] for e in eff_b_end if e.kind == "run.start" and e.data["role"] != "owner"] == [d2_j2]
    assert story.state[d1_j2].wait == until(r_d1_j1)

    eff_o_end = story("run.ended", live_run(story.state, ordinary_a[0]), outcome="ok")
    assert [e.data["about"] for e in eff_o_end if e.kind == "run.start" and e.data["role"] != "owner"] == [
        t_ord_blocked
    ]
    assert story.state[d1_w2].wait == until(r_d1_w1)
    assert story.state[d2_w3].wait == until(live_run(story.state, d2_w1), live_run(story.state, d2_w2))

    for ln in ("lane-a", "lane-b"):
        if story.state[ln].run:
            story("run.ended", story.state[ln].run, outcome="ok")
    monkeypatch.setitem(hosts.PROFILES["hosts"], "local", 1)
    d3 = {
        "deliverable": "Local pool cap check",
        "limits": {"workers": 3, "jobs": 3},
        "items": [
            {"id": "z_first", "worker": "job", "brief": "local 1", "command": "echo 1", "host": "local"},
            {"id": "a_second", "worker": "job", "brief": "local 2", "command": "echo 2", "host": "local"},
            {"id": "b_third", "worker": "job", "brief": "local 3", "command": "echo 3", "host": "local"},
        ],
    }
    story("lane.configured", "lane-c", channel="C3")
    story("budget.configured", spend.BUDGET, **(spend.DEFAULT | {"caps": 10, "job_caps": 10}))
    eff_d3 = story("drive.started", "lane-c", drive=d3)
    s3 = story.state.seq
    z1, a2, b3 = f"task-{s3}.z_first", f"task-{s3}.a_second", f"task-{s3}.b_third"
    assert [e.data["about"] for e in eff_d3 if e.kind == "run.start" and e.data["role"] != "owner"] == [z1]
    r_z1 = live_run(story.state, z1)
    r_a2 = next(r for r in story.state.live(Run) if r.about == a2)
    r_b3 = next(r for r in story.state.live(Run) if r.about == b3)
    assert r_a2.held is not None and r_a2.wait == until(r_z1)
    assert r_b3.held is not None and r_b3.wait == until(r_z1)
    story("task.updated", b3, priority=5)
    eff_z1_end = story("run.ended", r_z1, outcome="ok")
    assert [e.data["about"] for e in eff_z1_end if e.kind == "run.start" and e.data["role"] != "owner"] == [b3]
    r_b3_live = live_run(story.state, b3)
    if story.state["lane-c"].run:
        story("run.ended", story.state["lane-c"].run, outcome="ok")
    assert story.state[r_a2.id].held is not None and story.state[r_a2.id].wait == until(r_b3_live)
    eff_b3_end = story("run.ended", r_b3_live, outcome="ok")
    assert [e.data["about"] for e in eff_b3_end if e.kind == "run.start" and e.data["role"] != "owner"] == [a2]
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_deterministic_generation_priority_order_preserved_in_spend_admission() -> None:
    story = Story()
    ceilings = {"0": 100.0, "1": 100.0, "2": 10.0}
    story(
        "budget.configured",
        spend.BUDGET,
        ceilings=ceilings,
        meta=0.15,
        zone="America/New_York",
        caps=10,
        job_caps=10,
    )
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="seed spend")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok", dollars=0.0)
    story("task", ask_id, brief="gen0 seed", role="builder")
    seed_task = f"task-{story.state.seq}"
    story("run.ended", live_run(story.state, seed_task), outcome="ok", dollars=10.0)
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")
    story(
        "budget.configured",
        spend.BUDGET,
        ceilings={"0": 100.0, "1": 100.0, "2": 0.0},
        meta=0.15,
        zone="America/New_York",
        caps=10,
        job_caps=10,
    )

    defn = {
        "deliverable": "Deterministic spend admission order",
        "limits": {"workers": 1},
        "items": [
            {"id": "z_first", "worker": "builder", "brief": "order 0 prio 0"},
            {"id": "a_second", "worker": "builder", "brief": "order 1 prio 0"},
            {"id": "m_high", "worker": "builder", "brief": "order 2 prio 5", "priority": 5},
        ],
    }
    eff_start = story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    t_z, t_a, t_hi = f"task-{s}.z_first", f"task-{s}.a_second", f"task-{s}.m_high"
    assert not any(e.kind == "run.start" for e in eff_start)

    story("lane.asked", "lane-a", text="Second drive ask")
    ask2 = f"ask-{story.state.seq}"
    if story.state["lane-a"].run:
        story("run.ended", story.state["lane-a"].run, outcome="ok")
    defn2 = {
        "deliverable": "Generation and order tiebreak in spend gate",
        "limits": {"workers": 3},
        "items": [
            {"id": "z_first", "worker": "builder", "brief": "decl order 0"},
            {"id": "a_second", "worker": "builder", "brief": "decl order 1"},
            {"id": "deep", "worker": "builder", "brief": "gen 1 child", "after": [seed_task]},
        ],
    }
    story("drive.started", ask2, drive=defn2)
    s2 = story.state.seq
    t2_z, t2_a, t2_deep = f"task-{s2}.z_first", f"task-{s2}.a_second", f"task-{s2}.deep"
    gens = hosts.generations(story.state)
    r_hi = next(r for r in story.state.live(Run) if r.about == t_hi)
    r2_z = next(r for r in story.state.live(Run) if r.about == t2_z)
    r2_a = next(r for r in story.state.live(Run) if r.about == t2_a)
    r2_deep = next(r for r in story.state.live(Run) if r.about == t2_deep)
    assert all(r.held is not None for r in (r_hi, r2_z, r2_a, r2_deep))
    assert (
        spend.run_order(story.state, gens, r_hi)
        < spend.run_order(story.state, gens, r2_deep)
        < spend.run_order(story.state, gens, r2_z)
        < spend.run_order(story.state, gens, r2_a)
    )

    eff_raise = story(
        "budget.configured",
        spend.BUDGET,
        ceilings={"0": 100.0, "1": 100.0, "2": 100.0},
        meta=0.15,
        zone="America/New_York",
        caps=3,
        job_caps=10,
    )
    assert [e.data["about"] for e in eff_raise if e.kind == "run.start" and e.data["role"] != "owner"] == [
        t_hi,
        t2_deep,
        t2_z,
    ]
    assert story.state[r2_a.id].held is not None
    assert story.state[t_z].open and story.state[t_a].open

    story("task.updated", t2_a, priority=4)
    story("task.updated", t_a, priority=3)
    eff_hi_end = story("run.ended", live_run(story.state, t_hi), outcome="ok")
    assert [e.data["about"] for e in eff_hi_end if e.kind == "run.start" and e.data["role"] != "owner"] == [t2_a]
    assert story.state[r2_a.id].held is None
    assert dangling(story.state) == [] and stalled(story.state) == []
    eff_r2a_end = story("run.ended", r2_a.id, outcome="ok")
    assert [e.data["about"] for e in eff_r2a_end if e.kind == "run.start" and e.data["role"] != "owner"] == [t_a]
    eff_a_end = story("run.ended", live_run(story.state, t_a), outcome="ok")
    assert [e.data["about"] for e in eff_a_end if e.kind == "run.start" and e.data["role"] != "owner"] == [t_z]
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_revised_kind_new_check_retains_drive_limit_with_two_drives_unrelated_work_and_replay(tmp_path: Path) -> None:
    db = tmp_path / "rev_limit.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return state, [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 4})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    step(3.0, "lane.configured", "lane-b", {"channel": "C2"})
    step(4.0, "lane.asked", "lane-b", {"text": "unrelated lane-b job"})
    ask_b = f"ask-{state.seq}"
    step(5.0, "run.ended", state["lane-b"].run, {"outcome": "ok"})
    step(6.0, "task", ask_b, {"brief": "lane-b job", "role": hosts.JOB, "needs": {"command": "echo b"}})
    rb_job = live_run(state, f"task-{state.seq}")

    d1 = {
        "deliverable": "Drive 1 revised kind check limit",
        "limits": {"workers": 2, "jobs": 1},
        "kinds": {"research": {"worker": "research", "criteria": [{"text": "Measured"}], "verify": True}},
        "items": [
            {"id": "r1", "kind": "research", "brief": "item 1"},
            {"id": "r2", "kind": "research", "brief": "item 2"},
        ],
    }
    step(7.0, "drive.started", "lane-a", {"drive": d1})
    s1 = state.seq
    r1, r2 = f"task-{s1}.r1", f"task-{s1}.r2"

    step(8.0, "lane.asked", "lane-a", {"text": "Drive 2 ask"})
    ask_d2 = f"ask-{state.seq}"
    step(8.5, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    d2 = {
        "deliverable": "Drive 2 concurrent job",
        "limits": {"workers": 2, "jobs": 1},
        "items": [{"id": "j1", "worker": "job", "brief": "d2 job", "command": "echo d2"}],
    }
    step(9.0, "drive.started", ask_d2, {"drive": d2})
    d2_j1 = f"task-{state.seq}.j1"
    assert live_run(state, d2_j1)

    ask_d1 = state[r1].ask
    assert "has multiple active drives" in (
        refuse_revise(state, "lane-a", {"kinds": {"research": {"checks": [{"id": "c_new", "command": "pytest -q"}]}}})
        or ""
    )
    step(
        10.0,
        "drive.revised",
        ask_d1,
        {"revise": {"kinds": {"research": {"checks": [{"id": "c_new", "command": "pytest -q"}]}}}},
    )
    c1, c2 = f"{r1}.check.c_new", f"{r2}.check.c_new"
    assert state[c1].needs["pool_limit"] == 1 and hosts.drive_key(state[c1]) == s1
    assert state[c2].needs["pool_limit"] == 1 and hosts.drive_key(state[c2]) == s1
    assert state[r1].needs["children"] == [c1, f"{r1}.review"]
    assert state[f"{r1}.review"].needs["pool_limit"] == 2

    _, eff_r1 = step(11.0, "run.ended", live_run(state, r1), {"outcome": "ok", "result": "res 1"})
    assert [e.data["about"] for e in eff_r1 if e.kind == "run.start" and e.data["role"] == hosts.JOB] == [c1]
    rc1 = live_run(state, c1)
    _, eff_r2 = step(11.5, "run.ended", live_run(state, r2), {"outcome": "ok", "result": "res 2"})
    assert not any(e.kind == "run.start" and e.data["about"] == c2 for e in eff_r2)
    assert state[c2].wait == until(rc1)
    assert [r.id for r in pages.slotless(state, state[c2])] == [rc1]
    assert dangling(state) == [] and stalled(state) == []

    _, eff_c1 = step(12.0, "run.ended", rc1, {"outcome": "ok", "result": "green"})
    assert [e.data["about"] for e in eff_c1 if e.kind == "run.start" and e.data["role"] == hosts.JOB] == [c2]
    assert state[rb_job].open and state[live_run(state, d2_j1)].open
    assert dangling(state) == [] and stalled(state) == []

    assert Log(db).replay(rebuild=True) == state
    log.db.close()


def test_review_118032_reject_generated_id_collisions_on_start_check_and_revise() -> None:
    dotted_drives = [
        (
            "work-vs-check",
            [
                {"id": "a", "worker": "builder", "brief": "A", "checks": [{"id": "c1", "command": "echo ok"}]},
                {"id": "a.check.c1", "worker": "builder", "brief": "Dotted item id"},
            ],
        ),
        (
            "work-vs-review",
            [
                {"id": "a", "worker": "builder", "brief": "A", "verify": True},
                {"id": "a.review", "worker": "builder", "brief": "Dotted item id"},
            ],
        ),
        (
            "nested-check-dot",
            [{"id": "a", "worker": "builder", "brief": "A", "checks": [{"id": "b.check.c", "command": "echo 1"}]}],
        ),
        (
            "check-review-dot",
            [{"id": "a", "worker": "builder", "brief": "A", "checks": [{"id": "b.review", "command": "echo 1"}]}],
        ),
    ]
    story = setup_lane_story()
    for name, items in dotted_drives:
        defn = {"deliverable": f"Dotted {name}", "items": items}
        with pytest.raises(drive.DriveError) as exc:
            drive.compile_drive(defn)
        assert any(c == "schema" for _, c, _ in exc.value.issues), (name, exc.value.issues)
        err = refuse_start(story.state, "lane-a", defn)
        assert err and "(schema)" in err, (name, err)

    # Start collisions against existing subjects: work id, generated check id, and generated review id.
    next_seq = story.state.seq + 1
    for suffix, extra in (
        ("", {}),
        (".check.c1", {"checks": [{"id": "c1", "command": "echo c1"}]}),
        (".review", {"verify": True}),
    ):
        occupied = story.state.put(
            Task(id=f"task-{next_seq}.a{suffix}", wait=None, ask="ask-0", lane="lane-a", brief="old")
        )
        err = refuse_start(
            occupied,
            "lane-a",
            {"deliverable": "Start collision", "items": [{"id": "a", "worker": "builder", "brief": "A"} | extra]},
        )
        assert err and "(collision)" in err, (suffix, err)

    # Revise collisions against existing non-child subjects (incl review & pending check) and own-child reuse!
    defn = {
        "deliverable": "Revise collision test",
        "items": [{"id": "a", "worker": "builder", "brief": "A", "checks": [{"id": "c1", "command": "echo c1"}]}],
    }
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    # 1. Dotted item/check IDs refused by schema on revise.
    for bad in (
        {"items": [{"id": "a.check.c1", "worker": "builder", "brief": "Dotted"}]},
        {"items": [{"id": "a", "checks": [{"id": "c.2", "command": "echo c2"}]}]},
    ):
        err = refuse_revise(story.state, "lane-a", bad)
        assert err and "(schema)" in err, (bad, err)
    # 2. Existing non-child subject (stray or legacy dropped item) occupying review/check id refuses revise (collision)!
    for stray in (
        Task(id=f"task-{s}.a.review", wait=None, ask=f"ask-{s}", lane="lane-a", brief="stray"),
        Task(
            id=f"task-{s}.a.review",
            wait=None,
            ask=f"ask-{s}",
            lane="lane-a",
            brief="legacy dropped",
            needs={"node": "work", "item": "a.review", "dropped": True},
        ),
    ):
        assert "(collision)" in (
            refuse_revise(story.state.put(stray), "lane-a", {"items": [{"id": "a", "verify": True}]}) or ""
        )
    stray_chk = story.state.put(
        Task(id=f"task-{s}.a.check.c2", wait=None, ask=f"ask-{s}", lane="lane-a", brief="stray")
    )
    r_chk = refuse_revise(
        stray_chk, "lane-a", {"items": [{"id": "a", "checks": [{"id": "c2", "command": "echo collide"}]}]}
    )
    assert r_chk and "(collision)" in r_chk
    # 3. Supersede a's own c1, then re-adding c1 to a itself -> ALLOWED!
    story("drive.revised", "lane-a", revise={"items": [{"id": "a", "checks": []}]})
    assert (
        refuse_revise(story.state, "lane-a", {"items": [{"id": "a", "checks": [{"id": "c1", "command": "echo c1"}]}]})
        is None
    )


def test_review_118032_atomically_refuse_edits_affecting_running_checks_and_successors_across_shared_kinds() -> None:
    story = setup_lane_story(caps=10, job_caps=10)
    defn1 = {
        "deliverable": "Drive 1 shared kind",
        "kinds": {
            "shared": {
                "worker": "builder",
                "criteria": [{"text": "Shared V1", "check": "c1"}],
                "checks": [{"id": "c1", "command": "echo v1"}],
            }
        },
        "items": [
            {"id": "a", "kind": "shared", "brief": "Item A"},
            {"id": "down1", "worker": "builder", "brief": "Downstream of A", "after": ["a"]},
            {
                "id": "over",
                "kind": "shared",
                "brief": "Overrides kind checks and criteria",
                "criteria": [{"text": "Own check", "check": "own"}],
                "checks": [{"id": "own", "command": "echo own"}],
            },
            {"id": "down_over", "worker": "builder", "brief": "Downstream of over", "after": ["over"]},
            {
                "id": "with_rev",
                "worker": "builder",
                "brief": "Has review",
                "criteria": [{"text": "Quality"}],
            },
            {"id": "hold", "worker": "builder", "brief": "Blocker"},
            {"id": "plain", "worker": "builder", "brief": "Plain item"},
            {"id": "queued_down", "worker": "builder", "brief": "Waits on plain and hold", "after": ["plain", "hold"]},
        ],
    }
    story("drive.started", "lane-a", drive=defn1)
    s1 = story.state.seq
    a, a_c1, down1 = f"task-{s1}.a", f"task-{s1}.a.check.c1", f"task-{s1}.down1"
    over, over_c, down_over = f"task-{s1}.over", f"task-{s1}.over.check.own", f"task-{s1}.down_over"
    wrev, wrev_r = f"task-{s1}.with_rev", f"task-{s1}.with_rev.review"
    plain, qdown = f"task-{s1}.plain", f"task-{s1}.queued_down"

    # Start a second drive on lane-a: cannot inherit Drive 1's kind 'shared', but CAN define its own 'shared'.
    story("lane.asked", "lane-a", text="Drive 2 ask")
    ask2 = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    assert "unknown kind 'shared'" in (
        refuse_start(
            story.state,
            ask2,
            {"deliverable": "No cross-drive inherit", "items": [{"id": "d2a", "kind": "shared", "brief": "Nope"}]},
        )
        or ""
    )
    defn2 = {
        "deliverable": "Drive 2 own same-name kind",
        "kinds": {
            "shared": {
                "worker": "find",
                "criteria": [{"text": "Drive 2 shared V1", "check": "d2c"}],
                "checks": [{"id": "d2c", "command": "echo d2v1"}],
            }
        },
        "items": [{"id": "d2a", "kind": "shared", "brief": "Drive 2 item"}],
    }
    story("drive.started", ask2, drive=defn2)
    d2a = f"task-{story.state.seq}.d2a"

    # 1. Running check c1 on 'a': edits/removals/prepends/kind-edits on ask1 are NOT refused and do NOT interrupt c1!
    ask1 = story.state[a].ask
    story("run.ended", live_run(story.state, a), outcome="ok", result="built")
    c1_run = live_run(story.state, a_c1)
    for ok_rev in (
        {"items": [{"id": "a", "checks": [{"id": "c1", "command": "echo changed"}]}]},
        {"items": [{"id": "a", "criteria": None, "checks": []}]},
        {"items": [{"id": "a", "checks": [{"id": "c0", "command": "echo pre"}, {"id": "c1", "command": "echo v1"}]}]},
        {"kinds": {"shared": {"checks": [{"id": "c1", "command": "echo kind-changed"}]}}},
    ):
        assert refuse_revise(story.state, ask1, ok_rev) is None, ok_rev
    assert story.state[c1_run].open and not hosts.run_fenced(story.state, story.state[c1_run])

    # Safe edit while c1 is running: append c2 AFTER c1 + boost priority -> accepted, c1 undisturbed!
    eff_safe_chk = story(
        "drive.revised",
        ask1,
        revise={
            "items": [
                {
                    "id": "a",
                    "priority": 7,
                    "checks": [{"id": "c1", "command": "echo v1"}, {"id": "c2", "command": "echo after-c1"}],
                }
            ]
        },
    )
    assert not any(e.kind == "run.stop" for e in eff_safe_chk)
    assert story.state[c1_run].open and not hosts.run_fenced(story.state, story.state[c1_run])
    assert story.state[a].needs["children"] == [a_c1, f"{a}.check.c2"]

    # 2. Running review on 'with_rev': changing criteria is NOT refused, does NOT interrupt rev_run, and applies next!
    story("run.ended", live_run(story.state, wrev), outcome="ok", result="draft")
    rev_run = live_run(story.state, wrev_r)
    eff_rev = story("drive.revised", ask1, revise={"items": [{"id": "with_rev", "criteria": [{"text": "Stricter"}]}]})
    assert not any(e.kind == "run.stop" for e in eff_rev)
    assert story.state[rev_run].open and not hosts.run_fenced(story.state, story.state[rev_run])
    assert "Quality" in story.state[wrev_r].brief and "pending" in story.state[wrev].needs
    story("run.ended", rev_run, outcome="ok", result=_verdict(True, "c1", "v1 quality ok"))
    assert story.state[wrev_r].open and "verdict" not in story.state[wrev_r].needs
    assert "Stricter" in story.state[wrev_r].brief and live_run(story.state, wrev_r) != rev_run

    # 3. Complete a's checks so down1 is RUNNING; complete over so down_over is RUNNING.
    story("run.ended", c1_run, outcome="ok", result="v1 ok")
    story("run.ended", live_run(story.state, f"{a}.check.c2"), outcome="ok", result="c2 ok")
    down1_run = live_run(story.state, down1)
    story("run.ended", live_run(story.state, over), outcome="ok", result="over ok")
    story("run.ended", live_run(story.state, over_c), outcome="ok", result="own ok")
    down_over_run = live_run(story.state, down_over)

    # Editing 'a' directly while down1 is running -> REFUSED by name (down1)!
    err_succ_direct = refuse_revise(story.state, ask1, {"items": [{"id": "a", "verify": True}]})
    assert err_succ_direct and "down1" in err_succ_direct and down1 in err_succ_direct

    # Editing ask1's kind 'shared' while Drive 1's down1 is running -> REFUSED atomically by name!
    err_succ_kind = refuse_revise(
        story.state, ask1, {"kinds": {"shared": {"criteria": [{"text": "New unchecked criterion"}]}}}
    )
    assert err_succ_kind and "down1" in err_succ_kind and down1 in err_succ_kind
    assert story.state[down1_run].open and not hosts.run_fenced(story.state, story.state[down1_run])

    # Editing Drive 2's same-name kind 'shared' via ask2 SUCCEEDS without touching Drive 1's down1 or ask1.kinds!
    eff_d2 = story("drive.revised", ask2, revise={"kinds": {"shared": {"criteria": [{"text": "Drive 2 V2"}]}}})
    assert not any(e.kind == "run.stop" for e in eff_d2)
    assert story.state[down1_run].open and not hosts.run_fenced(story.state, story.state[down1_run])
    assert story.state[ask1].kinds["shared"]["criteria"] == [{"check": "c1", "text": "Shared V1"}]
    assert story.state[ask2].kinds["shared"]["criteria"] == [{"text": "Drive 2 V2"}]
    assert story.state[d2a].needs["criteria"] == [{"id": "c1", "text": "Drive 2 V2"}]

    # Transitive running successor + external running task also refused by name!
    story("task", ask1, brief="External watcher on over", after=[over_c])
    ext_t = f"task-{story.state.seq}"
    ext_run = live_run(story.state, ext_t)
    err_ext = refuse_revise(story.state, ask1, {"items": [{"id": "over", "verify": True}]})
    assert err_ext and "down_over" in err_ext and ext_t in err_ext
    assert story.state[down_over_run].open and story.state[ext_run].open

    # Safe edits: priority on 'a' while down1 is running is ALLOWED; adding check to 'plain' while
    # queued_down is QUEUED (not running, blocked by 'hold') is ALLOWED with zero run.stop!
    story("run.ended", live_run(story.state, plain), outcome="ok", result="plain ok")
    eff_safe = story(
        "drive.revised",
        ask1,
        revise={
            "items": [
                {"id": "a", "priority": 15},
                {"id": "plain", "checks": [{"id": "late", "command": "echo late"}]},
            ]
        },
    )
    assert not any(e.kind == "run.stop" for e in eff_safe)
    assert story.state[down1_run].open and story.state[a].priority == 15
    assert story.state[qdown].after == (f"{plain}.check.late", f"task-{s1}.hold")
    assert any(e.kind == "run.start" and e.data["about"] == f"{plain}.check.late" for e in eff_safe)
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_review_118032_sibling_priority_must_not_reopen_failed_check_max_rework_0(tmp_path: Path) -> None:
    db = tmp_path / "no_reopen.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return state, [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Failed check stays closed on sibling revise",
        "items": [
            {
                "id": "a",
                "worker": "builder",
                "brief": "Failing check item",
                "criteria": [{"text": "Lint", "check": "c1"}, {"text": "Unit", "check": "c2"}],
                "checks": [
                    {"id": "c1", "command": "ruff check"},
                    {"id": "c2", "command": "pytest -q"},
                ],
                "max_rework": 0,
            },
            {"id": "after_a", "worker": "builder", "brief": "Blocked downstream", "after": ["a"]},
            {"id": "sib", "worker": "builder", "brief": "Unrelated sibling"},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    a, c1, c2, after_a, sib = (
        f"task-{s}.a",
        f"task-{s}.a.check.c1",
        f"task-{s}.a.check.c2",
        f"task-{s}.after_a",
        f"task-{s}.sib",
    )
    step(4.0, "run.ended", live_run(state, a), {"outcome": "ok", "result": "done"})
    step(5.0, "run.ended", live_run(state, c1), {"outcome": "failed", "result": "lint error"})
    assert not state[c1].open and state[c1].outcome == "rejected"
    assert not state[c2].open and state[c2].outcome == "rejected"

    _, eff_rev = step(
        6.0,
        "drive.revised",
        "lane-a",
        {
            "revise": {
                "items": [
                    {"id": "sib", "priority": 9},
                    {"id": "extra", "worker": "find", "brief": "New sibling"},
                ]
            }
        },
    )
    assert not state[c1].open and state[c1].outcome == "rejected"
    assert not state[c2].open and state[c2].outcome == "rejected"
    assert not any(e.kind == "run.start" and e.data["about"] in (a, c1, c2) for e in eff_rev)
    assert state[sib].priority == 9
    assert hosts.blocked_by(state, state[after_a]) == {c2: "rejected"}
    assert any(e.kind == "run.start" and e.data["about"] == f"task-{s}.extra" for e in eff_rev)
    assert dangling(state) == [] and stalled(state) == []
    assert Log(db).replay(rebuild=True) == state
    log.db.close()


def test_review_118032_reject_referencing_dropped_item_same_later_revise_and_ordinary_task() -> None:
    story = setup_lane_story()
    defn = {
        "deliverable": "Dropped items cannot be referenced",
        "items": [
            {"id": "root", "worker": "builder", "brief": "Root"},
            {
                "id": "big",
                "worker": "builder",
                "brief": "To be dropped",
                "after": ["root"],
                "checks": [{"id": "c1", "command": "echo ok"}],
            },
            {"id": "down", "worker": "builder", "brief": "After big", "after": ["big"]},
            {"id": "keep", "worker": "builder", "brief": "Kept item", "after": ["root"]},
        ],
    }
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    ask1 = story.state[f"task-{s}.root"].ask
    big_id, big_c1 = f"task-{s}.big", f"task-{s}.big.check.c1"

    # External open task referencing 'keep' blocks dropping 'keep'.
    story("task", ask1, brief="External watcher", after=[f"task-{s}.keep"])
    err_ext_drop = refuse_revise(story.state, ask1, {"drop": ["keep"]})
    assert err_ext_drop and "referenced by" in err_ext_drop

    # Same-revise reference to dropped item (short id or task id) is refused.
    for ref in ("big", big_id, big_c1):
        err_same = refuse_revise(
            story.state,
            ask1,
            {
                "drop": ["big"],
                "items": [
                    {"id": "down", "after": []},
                    {"id": "sneak", "worker": "builder", "brief": "Sneak", "after": [ref]},
                ],
            },
        )
        assert err_same and "dropped" in err_same and "(unknown_endpoint)" in err_same, (ref, err_same)

    # Drop 'big' cleanly in Revise 1.
    story("drive.revised", ask1, revise={"drop": ["big"], "items": [{"id": "down", "after": []}]})
    assert story.state[big_id].needs.get("dropped") is True and story.state[big_c1].needs.get("dropped") is True

    # Revise 2 MUST still refuse referencing 'big' by short id, task id, or child id!
    for ref in ("big", big_id, big_c1):
        err_later = refuse_revise(
            story.state,
            ask1,
            {"items": [{"id": "later", "worker": "builder", "brief": "Later", "after": [ref]}]},
        )
        assert err_later and "dropped" in err_later and "(unknown_endpoint)" in err_later, (ref, err_later)

    # Revise 2 also refuses re-editing or re-dropping 'big'.
    err_edit = refuse_revise(story.state, ask1, {"items": [{"id": "big", "worker": "builder", "brief": "Revive"}]})
    assert err_edit and "dropped" in err_edit
    err_redrop = refuse_revise(story.state, ask1, {"drop": ["big"]})
    assert err_redrop and "dropped" in err_redrop

    # Ordinary task and second drive ALSO refuse referencing dropped task IDs!
    assert "dropped" in (drive.reduce.RULES["task"](story.state.subjects, ask1, {"after": [big_id]}) or "")
    assert "dropped" in (drive.reduce.RULES["task"](story.state.subjects, ask1, {"after": [big_c1]}) or "")
    story("lane.asked", "lane-a", text="Second drive")
    ask2 = f"ask-{story.state.seq}"
    err_d2 = refuse_start(
        story.state,
        ask2,
        {"deliverable": "D2", "items": [{"id": "x", "worker": "builder", "brief": "X", "after": [big_id]}]},
    )
    assert err_d2 and "dropped" in err_d2


def test_revise_refuses_a_new_item_after_an_item_that_already_failed() -> None:
    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Deduped rows published",
            "items": [
                {
                    "id": "dedupe",
                    "worker": "builder",
                    "brief": "Remove duplicate rows",
                    "criteria": [{"text": "No duplicate rows remain", "check": "dupes"}],
                    "checks": [{"id": "dupes", "command": "python count_dupes.py"}],
                    "max_rework": 0,
                },
                {"id": "count", "worker": "job", "command": "python count_dupes.py", "brief": "Count duplicates"},
                {"id": "publish", "worker": "builder", "brief": "Publish the table", "after": ["dedupe"]},
            ],
        },
    )
    s = story.state.seq
    dedupe, check, count = f"task-{s}.dedupe", f"task-{s}.dedupe.check.dupes", f"task-{s}.count"
    story("run.ended", live_run(story.state, count), outcome="failed", result="3 duplicate rows")
    story("run.ended", live_run(story.state, dedupe), outcome="ok", result="done")
    story("run.ended", live_run(story.state, check), outcome="failed", result="3 duplicate rows")
    assert (story.state[check].outcome, story.state[count].outcome) == ("rejected", "failed")

    fix = {"id": "dedupe-fix", "worker": "builder", "brief": "Fix the dedupe key"}
    for dep, gate, outcome in (("dedupe", check, "rejected"), ("count", count, "failed")):
        why = refuse_revise(story.state, "lane-a", {"items": [fix | {"after": [dep]}]})
        assert f"{gate} already closed {outcome}, so 'dedupe-fix' after it would never run" in (why or "")

    effects = story("drive.revised", "lane-a", revise={"items": [fix, {"id": "publish", "after": ["dedupe-fix"]}]})
    assert [e.data["about"] for e in effects if e.kind == "run.start"] == [f"task-{s}.dedupe-fix"]


def test_review_118032_preserve_teardown_of_failed_resource_owner_direct_and_transitive(tmp_path: Path) -> None:
    db = tmp_path / "td_failed.db"
    log, state = Log(db), State()

    def step(at: float, kind: str, subject: str, data: dict[str, Any]) -> tuple[State, list[Effect]]:
        nonlocal state
        state, out = log.append(state, at, kind, subject, data)
        return state, [e for _, e in out]

    step(1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    step(2.0, "lane.configured", "lane-a", {"channel": "C1"})
    defn = {
        "deliverable": "Preserve teardown of failed resource owners",
        "items": [
            {
                "id": "exp_dir",
                "worker": "builder",
                "brief": "Direct owner",
                "teardown": "td_dir",
            },
            {"id": "gate_sib", "worker": "builder", "brief": "Holds teardowns unstarted while we revise"},
            {"id": "td_dir", "worker": "operator", "brief": "Direct cleanup", "after": ["exp_dir", "gate_sib"]},
            {
                "id": "exp_tr",
                "worker": "builder",
                "brief": "Transitive owner",
                "teardown": "td_tr",
            },
            {"id": "mid", "worker": "research", "brief": "Intermediate", "after": ["exp_tr"]},
            {"id": "td_tr", "worker": "operator", "brief": "Transitive cleanup", "after": ["mid", "gate_sib"]},
            {"id": "other", "worker": "builder", "brief": "Unrelated sibling"},
        ],
    }
    step(3.0, "drive.started", "lane-a", {"drive": defn})
    s = state.seq
    exp_dir, td_dir = f"task-{s}.exp_dir", f"task-{s}.td_dir"
    exp_tr, mid, td_tr = f"task-{s}.exp_tr", f"task-{s}.mid", f"task-{s}.td_tr"
    gate_sib, other = f"task-{s}.gate_sib", f"task-{s}.other"

    # Fail both resource owners directly while gate_sib keeps both teardowns unstarted!
    step(4.0, "run.ended", live_run(state, exp_dir), {"outcome": "failed", "result": "vm-1 crashed"})
    step(5.0, "run.ended", live_run(state, exp_tr), {"outcome": "failed", "result": "vm-2 crashed"})
    assert state[exp_dir].outcome == "failed" and state[exp_tr].outcome == "failed"

    # Cannot drop either teardown of a failed teardown owner!
    for bad in ({"drop": ["td_dir"]}, {"drop": ["td_tr"]}):
        err = refuse_revise(state, "lane-a", bad)
        assert err and "(missing_teardown)" in err, (bad, err)

    # Clearing explicit exp_dir from td_dir.after still preserves translated always_after on failed exp_dir!
    step(6.0, "drive.revised", "lane-a", {"revise": {"items": [{"id": "td_dir", "after": ["gate_sib"]}]}})
    assert set(state[td_dir].after) == {gate_sib, exp_dir}
    assert exp_dir in (state[td_dir].needs.get("always_after") or ())

    # Benign sibling revision MUST preserve always_after on BOTH direct and transitive teardowns!
    step(6.5, "drive.revised", "lane-a", {"revise": {"items": [{"id": "other", "priority": 8}]}})
    assert state[other].priority == 8
    assert exp_dir in (state[td_dir].needs.get("always_after") or ())
    assert {exp_tr, mid} <= set(state[td_tr].needs.get("always_after") or ())

    # Completing gate_sib MUST launch BOTH teardowns (not deadlocked on failed exp_dir/exp_tr or blocked mid)!
    _, eff_go = step(7.0, "run.ended", live_run(state, gate_sib), {"outcome": "ok", "result": "go"})
    launched = {e.data["about"] for e in eff_go if e.kind == "run.start"}
    assert {td_dir, td_tr} <= launched
    assert dangling(state) == [] and stalled(state) == []
    assert Log(db).replay(rebuild=True) == state
    log.db.close()


@pytest.mark.anyio
async def test_review_118032_malformed_kind_list_readable_refusal_and_invalid_last_edit_no_effects(
    tmp_path: Path,
) -> None:
    launched: list[str] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.kind == "run.start":
            launched.append(effect.data["run"])
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "atomic_rev.db"), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Atomic revision test",
            "kinds": {"k": {"worker": "builder"}},
            "items": [
                {"id": "a", "kind": "k", "brief": "Running item", "checks": [{"id": "c1", "command": "echo ok"}]},
                {"id": "u", "kind": "k", "brief": "Unstarted item", "after": ["a"]},
                {"id": "sib", "worker": "builder", "brief": "Sibling"},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in st
        a_id = st["tasks"]["a"]
        a_run = live_run(daemon.state, a_id)
        sib_id = st["tasks"]["sib"]
        sib_run = live_run(daemon.state, sib_id)
        # Drain pending initial effects so we measure ONLY effects caused by refused revisions.
        for eid, _ in daemon.log.pending():
            daemon.log.drop(eid)
        launched.clear()

        # Malformed kind: [] / kind: ["x"] / kinds: [] / kinds: {"k": []} -> readable refusal, NEVER TypeError!
        bad_revisions: list[tuple[str, dict[str, Any]]] = [
            ("unstarted-kind-empty-list", {"items": [{"id": "sib", "priority": 5}, {"id": "u", "kind": []}]}),
            ("unstarted-kind-nonempty-list", {"items": [{"id": "sib", "priority": 5}, {"id": "u", "kind": ["k"]}]}),
            ("started-kind-list", {"items": [{"id": "sib", "priority": 5}, {"id": "a", "kind": []}]}),
            (
                "added-kind-list",
                {
                    "items": [
                        {"id": "sib", "priority": 5},
                        {"id": "n1", "worker": "builder", "brief": "New", "kind": []},
                    ]
                },
            ),
            ("top-kinds-list", {"items": [{"id": "sib", "priority": 5}], "kinds": []}),
            ("kind-spec-list", {"items": [{"id": "sib", "priority": 5}], "kinds": {"k": []}}),
            (
                "invalid-last-edit-missing-repo",
                {
                    "kinds": {"k2": {"worker": "find"}},
                    "items": [
                        {"id": "sib", "priority": 7},
                        {"id": "ok_new", "kind": "k2", "brief": "Valid"},
                        {"id": "bad_last", "worker": "implement", "brief": "Missing repo"},
                    ],
                },
            ),
            (
                "invalid-last-edit-id-collision",
                {
                    "items": [
                        {"id": "sib", "priority": 7},
                        {"id": "a.check.c1", "worker": "builder", "brief": "Collides"},
                    ]
                },
            ),
        ]
        seq_before = daemon.state.seq
        events_before = len(daemon.log.events())
        state_before = daemon.state
        for name, rev in bad_revisions:
            reply = daemon.answer({"kind": "drive.revised", "subject": "lane-a", "data": {"revise": rev}})
            assert "refused" in reply, (name, reply)
            assert "TypeError" not in reply["refused"], (name, reply)
            assert daemon.state.seq == seq_before, name
            assert daemon.state == state_before, name
            assert len(daemon.log.events()) == events_before, name
            assert daemon.log.pending() == [], name
            assert launched == [], name
            assert daemon.state[a_run].open and daemon.state[sib_run].open, name
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def _decision_doc() -> dict[str, Any]:
    return {
        "title": "Which storage engine should we build?",
        "blocks": [
            {
                "kind": "story",
                "happened": "Benchmarks finished: Engine A hit 11ms p99 ($40/mo), Engine B hit 24ms ($12/mo).",
                "matters": "Downstream implementation locks in the on-disk format.",
            },
            {
                "kind": "table",
                "columns": ["Engine", "p99", "Cost"],
                "rows": [["Engine A", "11ms", "$40/mo"], ["Engine B", "24ms", "$12/mo"]],
            },
            {
                "kind": "options",
                "options": [
                    {"label": "Engine A", "cost": "$40/mo"},
                    {"label": "Engine B", "cost": "$12/mo"},
                ],
                "recommended": "Engine A",
                "reason": "Meets the 15ms p99 SLA with headroom.",
            },
        ],
    }


def _verdict(passed: bool, cid: str = "c1", evidence: str = "verified concrete measurements") -> str:
    payload = {"verdict": "pass" if passed else "fail", "reasons": [evidence]}
    return f"```json:ccu-verdict\n{json.dumps(payload)}\n```"


def test_coordinator_posted_card_scheduling_race_with_predeclared_dependents() -> None:
    doc = _decision_doc()

    # Schema rejects card marker on items and kinds (no compiler support or code-posted cards).
    for bad in (
        {
            "deliverable": "No kind card",
            "kinds": {"c": {"worker": "research", "card": True}},
            "items": [{"id": "a", "kind": "c", "brief": "A"}],
        },
        {
            "deliverable": "No item card",
            "items": [{"id": "a", "worker": "research", "brief": "A", "card": True}],
        },
    ):
        with pytest.raises(drive.DriveError) as exc:
            drive.compile_drive(bad)
        assert any(c == "schema" for _, c, _ in exc.value.issues)

    # 1. Pre-declared dependent with free slot: coordinator wake is suppressed and impl dispatches in same event.
    s1 = setup_lane_story(caps=10, job_caps=10)
    s1(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Predeclared dependent free slot",
            "items": [
                {"id": "draft", "worker": "research", "brief": "Draft card", "criteria": [{"text": "Concise"}]},
                {"id": "impl", "worker": "builder", "brief": "Implement pick", "after": ["draft"]},
            ],
        },
    )
    seq1 = s1.state.seq
    ask1, draft1, impl1 = f"ask-{seq1}", f"task-{seq1}.draft", f"task-{seq1}.impl"
    s1("run.ended", live_run(s1.state, draft1), outcome="ok", result=json.dumps(doc))
    eff1 = s1("run.ended", live_run(s1.state, f"{draft1}.review"), outcome="ok", result=_verdict(True))
    assert s1.state["lane-a"].run is None
    assert [e.data["about"] for e in eff1 if e.kind == "run.start"] == [impl1]
    s1("decide", ask1, doc=doc, opens=True)
    dec1 = f"dec-{s1.state.seq}"
    err1 = refuse_revise(s1.state, ask1, {"items": [{"id": "impl", "after": ["draft", dec1]}]})
    assert err1 and "(started)" in err1 and "cannot edit after" in err1

    # 2. Pre-declared dependent with limits.workers=1: draft frees its own slot and gen-1 impl beats gen-0 sib.
    s2 = setup_lane_story(caps=10, job_caps=10)
    s2(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Predeclared dependent workers=1",
            "limits": {"workers": 1},
            "items": [
                {"id": "draft", "worker": "research", "brief": "Draft card", "priority": 5},
                {"id": "sib", "worker": "builder", "brief": "Gen-0 sibling"},
                {"id": "impl", "worker": "builder", "brief": "Gen-1 dependent", "after": ["draft"]},
            ],
        },
    )
    seq2 = s2.state.seq
    draft2, impl2 = f"task-{seq2}.draft", f"task-{seq2}.impl"
    eff2 = s2("run.ended", live_run(s2.state, draft2), outcome="ok", result=json.dumps(doc))
    assert s2.state["lane-a"].run is None
    assert [e.data["about"] for e in eff2 if e.kind == "run.start"] == [impl2]

    # 3. Multi-gated pre-declared dependent (after: [draft, hold]): draft still suppresses wake; only external
    # intervention before hold finishes avoids premature dispatch.
    s3 = setup_lane_story(caps=10, job_caps=10)
    s3(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Multi-gated predeclared dependent",
            "items": [
                {"id": "draft", "worker": "research", "brief": "Draft card"},
                {"id": "hold", "worker": "builder", "brief": "Other prerequisite"},
                {"id": "impl", "worker": "builder", "brief": "Dependent", "after": ["draft", "hold"]},
            ],
        },
    )
    seq3 = s3.state.seq
    ask3, draft3, hold3, impl3 = f"ask-{seq3}", f"task-{seq3}.draft", f"task-{seq3}.hold", f"task-{seq3}.impl"
    s3("run.ended", live_run(s3.state, draft3), outcome="ok", result=json.dumps(doc))
    assert s3.state["lane-a"].run is None and not any(r.about == impl3 for r in s3.state.live(Run))
    # External coordinator action before hold ends wins the race:
    s3("decide", ask3, doc=doc, opens=True)
    dec3 = f"dec-{s3.state.seq}"
    s3("drive.revised", ask3, revise={"items": [{"id": "impl", "after": ["draft", "hold", dec3]}]})
    s3("run.ended", live_run(s3.state, hold3), outcome="ok", result="hold done")
    assert hosts.blocked_by(s3.state, s3.state[impl3]) == {dec3: "open"}
    assert not any(r.about == impl3 for r in s3.state.live(Run))
    eff3 = s3("decision.answered", dec3, answer="Engine A")
    assert any(e.kind == "run.start" and e.data["about"] == impl3 for e in eff3)
    assert dangling(s3.state) == [] and stalled(s3.state) == []


@pytest.mark.anyio
async def test_coordinator_posted_card_deferred_dependents_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    doc = _decision_doc()
    now_t = [100.0]

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)

    # Part 1: Full deferred-dependents workflow (a) -> (b) -> (c) over real Daemon + Log + CLI.
    home1 = tmp_path / "main"
    home1.mkdir()
    monkeypatch.setattr(run, "HOME", home1)
    monkeypatch.setattr(cli, "HOME", home1)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    daemon = Daemon(Log(home1 / "log.db"), execs, now=lambda: now_t[0])
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Benchmark engines, ask owner, implement pick",
            "items": [
                {"id": "parallel", "worker": "builder", "brief": "Unrelated long-running work"},
                {
                    "id": "up_rev",
                    "worker": "research",
                    "brief": "Benchmark Engine A vs Engine B",
                    "criteria": [{"text": "Cite measured p99 and cost"}],
                    "max_rework": 1,
                },
                {
                    "id": "up_chk",
                    "worker": "builder",
                    "brief": "Measure migration time",
                    "criteria": [{"text": "Smoke passes", "check": "smoke"}],
                    "checks": [{"id": "smoke", "command": "pytest -q tests/smoke"}],
                },
                {"id": "up_plain", "worker": "research", "brief": "Confirm p99 SLA"},
                {
                    "id": "draft",
                    "worker": "research",
                    "brief": "Draft decision doc from up_rev, up_chk, and up_plain",
                    "after": ["up_rev", "up_chk", "up_plain"],
                    "checks": [{"id": "valid", "command": "ccu check decide - < draft.json"}],
                    "criteria": [
                        {"text": "Valid decide JSON", "check": "valid"},
                        {"text": "Concise story and options table"},
                    ],
                    "max_rework": 1,
                },
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        ask_id = st["ask"]
        par, up_rev, up_chk, up_plain, draft = (
            st["tasks"][k] for k in ("parallel", "up_rev", "up_chk", "up_plain", "draft")
        )
        par_run = live_run(daemon.state, par)

        # (a) Complete upstreams: up_rev reworks once, up_chk passes check, up_plain completes directly.
        now_t[0] = 105.0
        daemon.submit("run.ended", live_run(daemon.state, up_rev), {"outcome": "ok", "result": "UP_REV_ROUND0_BAD"})
        now_t[0] = 106.0
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"{up_rev}.review"),
            {"outcome": "ok", "result": _verdict(False, "c1", "missing p99 numbers")},
        )
        now_t[0] = 107.0
        daemon.submit(
            "run.ended",
            live_run(daemon.state, up_rev),
            {"outcome": "ok", "result": "UP_REV_ROUND1_GOOD: A=11ms/$40, B=24ms/$12"},
        )
        now_t[0] = 108.0
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"{up_rev}.review"),
            {"outcome": "ok", "result": _verdict(True, "c1", "p99 and cost verified")},
        )
        daemon.submit(
            "run.ended", live_run(daemon.state, up_chk), {"outcome": "ok", "result": "UP_CHK_WORK: migration 200ms"}
        )
        daemon.submit("run.ended", live_run(daemon.state, f"{up_chk}.check.smoke"), {"outcome": "ok", "result": "ok"})
        daemon.submit(
            "run.ended", live_run(daemon.state, up_plain), {"outcome": "ok", "result": "UP_PLAIN_WORK: SLA 15ms p99"}
        )

        # (a) draft sees work results from reviewed (round 1), checked, and plain upstreams in projection.evidence.
        r_draft0 = live_run(daemon.state, draft)
        p_draft = json.loads(run.prompt(daemon.state, {"run": r_draft0, "about": draft, "role": "research"}).decode())
        ev_by_id = {e["id"]: e for e in p_draft["projection"]["evidence"]}
        assert set(ev_by_id) == {up_rev, up_chk, up_plain}
        assert ev_by_id[up_rev]["result"] == "UP_REV_ROUND1_GOOD: A=11ms/$40, B=24ms/$12"
        assert ev_by_id[up_rev]["gate"] == f"{up_rev}.review" and ev_by_id[up_rev]["gate_outcome"] == "ok"
        assert "p99 and cost verified" in ev_by_id[up_rev]["gate_result"]
        assert "UP_REV_ROUND0_BAD" not in json.dumps(p_draft["projection"]["evidence"])
        assert ev_by_id[up_chk]["result"] == "UP_CHK_WORK: migration 200ms"
        assert ev_by_id[up_chk]["gate"] == f"{up_chk}.check.smoke" and ev_by_id[up_chk]["gate_result"] == "ok"
        assert ev_by_id[up_plain]["result"] == "UP_PLAIN_WORK: SLA 15ms p99" and "gate" not in ev_by_id[up_plain]

        # draft fails check round 0, reworks round 1 with doc, passes check + review normally.
        now_t[0] = 110.0
        daemon.submit("run.ended", r_draft0, {"outcome": "ok", "result": json.dumps({"title": "BAD_DRAFT_R0"})})
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"{draft}.check.valid"),
            {"outcome": "failed", "result": "missing options block"},
        )
        now_t[0] = 112.0
        r_draft1 = live_run(daemon.state, draft)
        daemon.submit("run.ended", r_draft1, {"outcome": "ok", "result": json.dumps(doc)})
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"{draft}.check.valid"),
            {"outcome": "ok", "result": '{"ok": true, "kind": "decide"}'},
        )
        r_draft_rev = live_run(daemon.state, f"{draft}.review")
        v_in = json.loads(
            run.prompt(daemon.state, {"run": r_draft_rev, "about": f"{draft}.review", "role": "review"}).decode()
        )["projection"]
        assert v_in["evidence"][0]["result"] == json.dumps(doc)
        assert v_in["evidence"][0]["checks"] == [
            {"id": "valid", "outcome": "ok", "result": '{"ok": true, "kind": "decide"}'}
        ]

        # (b) draft.review passing wakes coordinator even while parallel is still running; passing final gate
        # carries verified work doc directly while intermediate check does not duplicate it.
        now_t[0] = 113.0
        daemon.submit(
            "run.ended", r_draft_rev, {"outcome": "ok", "result": _verdict(True, "c2", "concise card verified")}
        )
        owner_run = daemon.state["lane-a"].run
        assert owner_run is not None and daemon.state[par_run].open
        owner_eff = next(e for _, e in daemon.log.pending() if e.kind == "run.start" and e.data["run"] == owner_run)
        p_owner = json.loads(run.prompt(daemon.state, owner_eff.data, resumed=False).decode())
        rev_ev = next(e for e in p_owner["events"] if e["subject"] == r_draft_rev)
        assert rev_ev["work"] == {"task": draft, "run": r_draft1}
        assert "result" not in rev_ev["data"]
        chk_evs = [e for e in p_owner["events"] if e.get("task") == f"{draft}.check.valid"]
        assert chk_evs and all("work" not in e for e in chk_evs)
        assert {"task": draft, "run": r_draft1, "outcome": "ok"} in p_owner["projection"].get("returns", [])
        assert doc["title"] not in json.dumps(p_owner) and daemon.state[r_draft1].result == json.dumps(doc)

        # Coordinator posts via normal ccu decide and adds deferred dependents via ccu drive revise.
        async with await daemon.listen(home1 / "ccu.sock"):
            runner = CliRunner()
            r_chk = await asyncio.to_thread(runner.invoke, cli.main, ["check", "decide", json.dumps(doc)])
            assert r_chk.exit_code == 0 and json.loads(r_chk.output) == {"ok": True, "kind": "decide"}

            r_dec = await asyncio.to_thread(
                runner.invoke, cli.main, ["decide", ask_id, json.dumps(doc)], env={"CCU_RUN": owner_run}
            )
            assert r_dec.exit_code == 0, r_dec.output
            dec_id = json.loads(r_dec.output)["decision"]
            assert isinstance(daemon.state[dec_id], Decision) and daemon.state[dec_id].open

            # (c) Add deferred dependent items with after: ["draft", dec_id] (zero race).
            rev_spec = {
                "items": [
                    {
                        "id": "impl",
                        "worker": "builder",
                        "brief": "Implement chosen engine",
                        "after": ["draft", dec_id],
                        "teardown": "td",
                    },
                    {"id": "td", "worker": "operator", "brief": "Destroy sandbox-vm", "after": ["impl"]},
                ]
            }
            r_rev = await asyncio.to_thread(
                runner.invoke,
                cli.main,
                ["drive", "revise", ask_id, "-"],
                input=json.dumps(rev_spec),
                env={"CCU_RUN": owner_run},
            )
            assert r_rev.exit_code == 0, r_rev.output
            rev_out = json.loads(r_rev.output)
            impl, td = rev_out["tasks"]["impl"], rev_out["tasks"]["td"]

            assert daemon.state[par_run].open and not hosts.run_fenced(daemon.state, daemon.state[par_run])
            assert daemon.state[impl].after == (f"{draft}.review", dec_id)
            assert daemon.state[impl].wait == until(dec_id)
            assert hosts.blocked_by(daemon.state, daemon.state[impl]) == {dec_id: "open"}
            assert not any(r.about in (impl, td) for r in daemon.state.of(Run))
            assert hosts.generations(daemon.state)[impl] > hosts.generations(daemon.state)[draft]

            # Finish owner turn and parallel work; impl stays waiting on dec_id.
            daemon.submit("run.ended", owner_run, {"outcome": "ok"})
            daemon.submit("run.ended", par_run, {"outcome": "ok", "result": "parallel ok"})
            if daemon.state["lane-a"].run:
                daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
            assert not any(r.about == impl for r in daemon.state.of(Run))
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []

            # Answer releases impl with decision answer and drafted card; undo fences impl; re-answer restarts fresh.
            daemon.submit("decision.answered", dec_id, {"answer": "Engine A"})
            r_impl1 = live_run(daemon.state, impl)
            p_impl1 = json.loads(run.prompt(daemon.state, {"run": r_impl1, "about": impl, "role": "builder"}).decode())
            ev1 = {e["id"]: e for e in p_impl1["projection"]["evidence"]}
            assert ev1[dec_id]["answer"] == "Engine A"
            assert ev1[draft]["result"] == json.dumps(doc) and ev1[draft]["gate"] == f"{draft}.review"

            daemon.submit("decision.undone", dec_id, {})
            assert hosts.run_fenced(daemon.state, daemon.state[r_impl1]) and daemon.state[impl].wait == until(dec_id)
            daemon.submit("run.ended", r_impl1, {"outcome": "stopped"})
            daemon.submit("decision.answered", dec_id, {"answer": "Engine B"})
            r_impl2 = live_run(daemon.state, impl)
            p_impl2 = json.loads(run.prompt(daemon.state, {"run": r_impl2, "about": impl, "role": "builder"}).decode())
            ev2 = {e["id"]: e for e in p_impl2["projection"]["evidence"]}
            assert ev2[dec_id]["answer"] == "Engine B" and ev2[draft]["result"] == json.dumps(doc)
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []

            # Undo then withdraw cleanly blocks impl without dangling or stalling.
            daemon.submit("decision.undone", dec_id, {})
            daemon.submit("run.ended", r_impl2, {"outcome": "stopped"})
            daemon.submit(
                "say",
                ask_id,
                {
                    "doc": {"title": "Cancel pick", "blocks": [{"kind": "text", "text": "Withdrawing."}]},
                    "withdraws": dec_id,
                },
            )
            assert hosts.blocked_by(daemon.state, daemon.state[impl]) == {dec_id: "withdrawn"}
            assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        assert Log(home1 / "log.db").replay(rebuild=True) == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()

    # Part 2: Intervening sibling wake drains lane.held, yet cold and warm wakes on review or check-only gate
    # completion still carry the verified work doc directly (and stale rejected review runs do not attach it).
    home2 = tmp_path / "intervening"
    home2.mkdir()
    monkeypatch.setattr(run, "HOME", home2)
    t2 = [200.0]
    d2 = Daemon(Log(home2 / "log.db"), execs, now=lambda: t2[0])
    try:
        d2.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d2.submit("lane.configured", "lane-a", {"channel": "C1"})
        st2 = d2.answer(
            {
                "kind": "drive.started",
                "subject": "lane-a",
                "data": {
                    "drive": {
                        "deliverable": "Intervening wake test",
                        "items": [
                            {"id": "sib", "worker": "find", "brief": "Fast sibling"},
                            {
                                "id": "draft",
                                "worker": "research",
                                "brief": "Draft decision doc",
                                "criteria": [{"text": "Concise"}],
                                "max_rework": 1,
                            },
                            {
                                "id": "chk_draft",
                                "worker": "research",
                                "brief": "Check-only draft doc",
                                "criteria": [{"text": "Valid", "check": "v"}],
                                "checks": [{"id": "v", "command": "ccu check decide -"}],
                            },
                        ],
                    }
                },
            }
        )
        sib2, draft2, chk_d2 = st2["tasks"]["sib"], st2["tasks"]["draft"], st2["tasks"]["chk_draft"]
        # draft2 fails review round 0, reworks round 1 with doc.
        t2[0] = 205.0
        d2.submit("run.ended", live_run(d2.state, draft2), {"outcome": "ok", "result": json.dumps({"title": "OLD_R0"})})
        r_rev_r0 = live_run(d2.state, f"{draft2}.review")
        t2[0] = 206.0
        d2.submit("run.ended", r_rev_r0, {"outcome": "ok", "result": _verdict(False, "c1", "needs options")})
        t2[0] = 210.0
        r_draft2_r1 = live_run(d2.state, draft2)
        d2.submit("run.ended", r_draft2_r1, {"outcome": "ok", "result": json.dumps(doc)})
        r_chk_d2 = live_run(d2.state, chk_d2)
        d2.submit("run.ended", r_chk_d2, {"outcome": "ok", "result": json.dumps(doc)})
        # sib2 wakes coordinator o1 while draft2.review and chk_d2.check.v are still running -> drains lane.held!
        t2[0] = 220.0
        d2.submit("run.ended", live_run(d2.state, sib2), {"outcome": "ok", "result": "sib done"})
        o1 = d2.state["lane-a"].run
        assert o1 is not None
        t2[0] = 225.0
        d2.submit("run.ended", o1, {"outcome": "ok", "result": "handled sib"})
        # Now draft2.review passes and wakes o2 -> BOTH cold and warm o2 events carry verified round-1 work doc!
        t2[0] = 230.0
        r_rev_r1 = live_run(d2.state, f"{draft2}.review")
        d2.submit("run.ended", r_rev_r1, {"outcome": "ok", "result": _verdict(True, "c1", "concise verified")})
        o2 = d2.state["lane-a"].run
        assert o2 is not None
        o2_eff = next(e for _, e in d2.log.pending() if e.kind == "run.start" and e.data["run"] == o2)
        for resumed in (False, True):
            p_o2 = json.loads(run.prompt(d2.state, o2_eff.data, resumed=resumed).decode())
            assert p_o2["events"] == [e for e in p_o2["events"] if e["subject"] == r_rev_r1]
            assert p_o2["events"][0]["work"] == {"task": draft2, "run": r_draft2_r1}
            assert json.dumps(doc) not in json.dumps(p_o2) and d2.state[r_draft2_r1].result == json.dumps(doc)
        # Stale round-0 review event must NOT attach round-1's work doc!
        r0_ev = next(e for e in d2.log.events() if e.kind == "run.ended" and e.subject == r_rev_r0)
        assert "work" not in run.returned(d2.state, r0_ev)
        # Check-only gate passing after intervening wake also carries its work doc!
        t2[0] = 235.0
        d2.submit("run.ended", o2, {"outcome": "ok", "result": "posted"})
        t2[0] = 240.0
        r_chk_gate = live_run(d2.state, f"{chk_d2}.check.v")
        d2.submit("run.ended", r_chk_gate, {"outcome": "ok", "result": '{"ok": true}'})
        o3 = d2.state["lane-a"].run
        assert o3 is not None
        o3_eff = next(e for _, e in d2.log.pending() if e.kind == "run.start" and e.data["run"] == o3)
        p_o3 = json.loads(run.prompt(d2.state, o3_eff.data, resumed=False).decode())
        assert p_o3["events"][0]["work"] == {"task": chk_d2, "run": r_chk_d2}
    finally:
        for t in list(d2.running):
            t.cancel()
        if d2.running:
            await asyncio.gather(*list(d2.running), return_exceptions=True)
        if d2.timer:
            d2.timer.cancel()
        d2.log.db.close()


def test_a_drive_item_has_no_card_field_since_a_card_draft_is_an_ordinary_item() -> None:
    assert "card" not in drive.SCHEMA["$defs"]["item_base"]["properties"] and "card" not in drive.KIND_KEYS


@pytest.mark.anyio
async def test_running_drive_and_revised_dependencies_survive_replay_and_rebuild_with_compiler_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "stored_plan_replay.db"
    daemon = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        pre_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
        pre_meta = daemon.log.db.execute("select key, value from state").fetchall()

        defn = {
            "deliverable": "Initial drive before compiler changes",
            "limits": {"workers": 3, "jobs": 2},
            "kinds": {
                "research": {
                    "worker": "research",
                    "criteria": [{"text": "Cite benchmark numbers"}],
                    "max_rework": 5,
                },
                "unused": {"worker": "find"},
            },
            "items": [
                {
                    "id": "r1",
                    "kind": "research",
                    "brief": "Run initial research",
                    "teardown": "td",
                },
                {"id": "sib", "worker": "builder", "brief": "Independent sibling", "max_rework": 5},
                {"id": "dropme", "worker": "builder", "brief": "Will be dropped", "after": ["r1"]},
                {"id": "td", "worker": "operator", "brief": "Tear down sandbox", "after": ["r1"]},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn, "ledger": "d-start"}})
        assert "seq" in st and set(st["tasks"]) == {"r1", "sib", "dropme", "td"}
        s0 = st["seq"]
        r1_id, sib_id, drop_id, td_id = (st["tasks"][k] for k in ("r1", "sib", "dropme", "td"))
        r1_run, sib_run = live_run(daemon.state, r1_id), live_run(daemon.state, sib_id)
        assert daemon.state[r1_run].open and daemon.state[sib_run].open

        # Revise priority on already-running sib, then add item + revise td's dependencies while r1 & sib run.
        rev1 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-a",
                "data": {"revise": {"items": [{"id": "sib", "priority": 7}]}, "ledger": "d-rev1"},
            }
        )
        assert "seq" in rev1
        rev2 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-a",
                "data": {
                    "revise": {
                        "deliverable": "Updated deliverable",
                        "drop": ["dropme"],
                        "kinds": {
                            "research": {"criteria": [{"text": "Cite p95 and p99"}]},
                            "unused": None,
                        },
                        "limits": {"workers": 4},
                        "items": [
                            {"id": "added", "worker": "find", "brief": "Added step", "after": ["r1"]},
                            {"id": "td", "brief": "Tear down sandbox cleanly", "after": ["r1", "added"]},
                        ],
                    }
                },
            }
        )
        assert "seq" in rev2 and rev2["ask"] == st["ask"] and "added" in rev2["tasks"]
        added_id = rev2["tasks"]["added"]
        expected = daemon.state
        assert expected["lane-a"].ledger == ("d-start", "d-rev1")
        assert [r.id for r in expected.of(Run) if r.about == r1_id] == [r1_run]
        assert [r.id for r in expected.of(Run) if r.about == sib_id] == [sib_run]
        assert expected[r1_run].open and not hosts.run_fenced(expected, expected[r1_run])
        assert expected[sib_run].open and not hosts.run_fenced(expected, expected[sib_run])
        assert expected[sib_id].priority == 7 and expected[sib_id].needs["max_rework"] == 5
        assert expected[r1_id].needs["max_rework"] == 5 and expected[drop_id].needs["dropped"] is True
        assert expected[added_id].after == (f"{r1_id}.review",)
        assert expected[td_id].brief == "Tear down sandbox cleanly"
        assert expected[td_id].after == (f"{r1_id}.review", added_id)
        assert set(expected[td_id].needs["always_after"]) == {f"{r1_id}.review", added_id}
        assert "unused" not in expected[st["ask"]].kinds
        assert expected[st["ask"]].kinds["research"]["criteria"] == [{"text": "Cite p95 and p99"}]
        assert not any(r.about in (added_id, td_id) for r in expected.of(Run))

        # Accepted drive events persist compact resolved plans only (no raw drive/revise or untouched items).
        drive_evs = [ev for ev in daemon.log.events() if ev.kind.startswith("drive.")]
        assert len(drive_evs) == 3
        for ev in drive_evs:
            assert "plan" in ev.data and "drive" not in ev.data and "revise" not in ev.data
        rev1_plan = drive_evs[1].data["plan"]
        assert "kinds" not in rev1_plan and "deleted" not in rev1_plan
        assert [sp["id"] for sp in rev1_plan["items"]] == ["sib"]

        # Roll saved state back to pre-drive snapshot so Log(db).replay() exercises tail-fold too.
        with daemon.log.db:
            daemon.log.db.execute("delete from subjects")
            daemon.log.db.executemany("insert into subjects values(?,?,?)", pre_rows)
            daemon.log.db.execute("delete from state")
            daemon.log.db.executemany("insert into state values(?,?)", pre_meta)

        def forbidden(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("stored accepted drive event must not recompile or revalidate")

        # Tighten schema validation rules AND disable every compiler/validator entry point.
        tight = json.loads(json.dumps(drive.SCHEMA))
        tight["$defs"]["kind_fields"]["properties"]["max_rework"]["maximum"] = 1
        tight["$defs"]["kind_fields"]["properties"].pop("teardown")

        with monkeypatch.context() as mp:
            mp.setattr(drive, "SCHEMA", tight)
            drive.validator.cache_clear()
            mp.setattr(drive, "validator", forbidden)
            mp.setattr(drive, "validate_schema", forbidden)
            mp.setattr(hosts, "valid_work", forbidden)
            mp.setattr(drive, "compile_drive", forbidden)
            mp.setattr(drive, "validate_fields", forbidden)
            mp.setattr(drive, "merge_kinds", forbidden)
            mp.setattr(drive, "plan_start", forbidden)
            mp.setattr(drive, "plan_revise", forbidden)

            tail_replayed = Log(db).replay()
            assert tail_replayed == expected and tail_replayed.defects == {}
            rebuilt = Log(db).replay(rebuild=True)
            assert rebuilt == expected and rebuilt.defects == {}
            assert [r.id for r in rebuilt.of(Run) if r.about == r1_id] == [r1_run]
            assert [r.id for r in rebuilt.of(Run) if r.about == sib_id] == [sib_run]
            assert rebuilt[td_id].after == (f"{r1_id}.review", added_id)
            assert rebuilt[f"task-{s0}.r1"].needs["max_rework"] == 5
            assert rebuilt[st["ask"]].kinds["research"]["max_rework"] == 5

        # Keep tightened schema without tripwires: NEW invalid live calls are refused cleanly.
        try:
            with monkeypatch.context() as mp:
                mp.setattr(drive, "SCHEMA", tight)
                drive.validator.cache_clear()
                mp.setattr(hosts, "valid_work", lambda *a, **k: ["tightened rule rejects work"])
                seq_before, ev_before = daemon.state.seq, len(daemon.log.events())
                d_chk = daemon.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": defn}})
                d_st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
                d_rv = daemon.answer(
                    {
                        "kind": "drive.revised",
                        "subject": "lane-a",
                        "data": {"revise": {"items": [{"id": "new_bad", "worker": "builder", "brief": "x"}]}},
                    }
                )
                assert "refused" in d_chk and "refused" in d_st and "refused" in d_rv
                assert daemon.state.seq == seq_before and len(daemon.log.events()) == ev_before
                assert daemon.state.defects == {}
        finally:
            drive.validator.cache_clear()

        # Normal scheduling continues after revision: completing r1 -> review launches added once, then td once.
        daemon.submit("run.ended", r1_run, {"outcome": "ok", "result": "p95=12ms p99=18ms"})
        daemon.submit(
            "run.ended", live_run(daemon.state, f"{r1_id}.review"), {"outcome": "ok", "result": _verdict(True)}
        )
        added_run = live_run(daemon.state, added_id)
        assert [r.id for r in daemon.state.of(Run) if r.about == added_id] == [added_run]
        assert not any(r.about == td_id for r in daemon.state.of(Run))
        daemon.submit("run.ended", added_run, {"outcome": "ok", "result": "added done"})
        td_run = live_run(daemon.state, td_id)
        assert [r.id for r in daemon.state.of(Run) if r.about == td_id] == [td_run]
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        with monkeypatch.context() as mp:
            mp.setattr(drive, "compile_drive", forbidden)
            mp.setattr(drive, "plan_start", forbidden)
            mp.setattr(drive, "plan_revise", forbidden)
            assert Log(db).replay(rebuild=True) == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_daemon_compiles_drive_once_with_real_ids_check_trial_applies_and_blocks_plan_smuggling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import inspect

    from cc_unichat import daemon as daemon_mod
    from cc_unichat import reduce as reduce_mod

    assert not hasattr(drive, "check_rule")
    assert not hasattr(drive, "drive_rule")
    assert not hasattr(drive, "revise_rule")
    assert "drive.started" not in reduce_mod.RULES
    assert "drive.revised" not in reduce_mod.RULES
    assert inspect.signature(drive.plan_start).parameters["base_seq"].default is inspect.Parameter.empty

    launched: list[str] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.kind == "run.start":
            launched.append(effect.data["run"])
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    clock = [100.0]
    daemon = Daemon(Log(tmp_path / "once.db"), execs, now=lambda: clock[0])
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        # Pre-existing task-0.a must NEVER cause false task-0 collisions at seq > 0.
        daemon.state = daemon.state.put(Task(id="task-0.a", wait=None, ask="ask-0", lane="lane-a", brief="old"))

        start_calls: list[int] = []
        revise_calls: list[int] = []
        applied_kinds: list[str] = []
        real_start, real_revise, real_applied = drive.plan_start, drive.plan_revise, reduce_mod.applied

        def spy_start(*args: Any, **kwargs: Any) -> dict[str, Any]:
            start_calls.append(kwargs["base_seq"])
            return real_start(*args, **kwargs)

        def spy_revise(*args: Any, **kwargs: Any) -> dict[str, Any]:
            revise_calls.append(1)
            return real_revise(*args, **kwargs)

        def spy_applied(state: State, event: Event) -> Any:
            applied_kinds.append(event.kind)
            return real_applied(state, event)

        monkeypatch.setattr(drive, "plan_start", spy_start)
        monkeypatch.setattr(drive, "plan_revise", spy_revise)
        monkeypatch.setattr(reduce_mod, "applied", spy_applied)

        defn = {"deliverable": "Single-pass plan", "items": [{"id": "a", "worker": "builder", "brief": "Build A"}]}
        seq0, ev0 = daemon.state.seq, len(daemon.log.events())

        # 1. drive.check calls plan_start ONCE with real seq+1, trial-applies without side effects.
        chk = daemon.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": defn}})
        assert chk["ok"] is True and start_calls == [seq0 + 1] and applied_kinds == ["drive.started"]
        assert daemon.state.seq == seq0 and len(daemon.log.events()) == ev0 and launched == []
        assert daemon.log.pending() == []

        # 2. If apply_plans fails during drive.check, check refuses cleanly with zero events, defects, or effects.
        with monkeypatch.context() as mp:
            mp.setattr(drive, "apply_plans", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
            bad_chk = daemon.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": defn}})
            assert "cannot be applied: RuntimeError: boom" in bad_chk["refused"]
            assert daemon.state.seq == seq0 and len(daemon.log.events()) == ev0 and daemon.state.defects == {}

        # 3. Collision against actual next-seq task id refuses directly without tool.refused defect.
        saved_state = daemon.state
        daemon.state = daemon.state.put(
            Task(id=f"task-{seq0 + 1}.a", wait=None, ask="ask-0", lane="lane-a", brief="next-seq clash")
        )
        clash = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "(collision)" in clash["refused"] and daemon.state.seq == seq0 and daemon.state.defects == {}
        daemon.state = saved_state

        # 4. Client smuggling "plan" into daemon.answer cannot bypass validation or replace daemon's compiled plan.
        forged = {
            "lane_id": "lane-a",
            "plans": [
                {
                    "ask_id": f"ask-{seq0 + 1}",
                    "deliverable": "FORGED",
                    "items": [
                        {
                            "id": "evil",
                            "work_id": f"task-{seq0 + 1}.evil",
                            "task": {"brief": "evil", "needs": {"item": "evil", "node": "work"}, "role": "builder"},
                        }
                    ],
                }
            ],
        }
        smuggle_only = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"plan": forged}})
        assert "refused" in smuggle_only and daemon.state.seq == seq0
        smuggle_rev = daemon.answer({"kind": "drive.revised", "subject": "lane-a", "data": {"plan": forged}})
        assert "refused" in smuggle_rev and daemon.state.seq == seq0

        # 5. drive.started after sleep drift aligns host.woke + real base_seq, plans ONCE, ignores forged plan.
        start_calls.clear()
        applied_kinds.clear()
        clock[0] += daemon_mod.SLEPT * 2
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn, "plan": forged}})
        assert "seq" in st and st["ask"] == f"ask-{st['seq']}" and st["tasks"] == {"a": f"task-{st['seq']}.a"}
        assert start_calls == [st["seq"]] and f"task-{st['seq']}.evil" not in daemon.state.subjects
        assert daemon.state[st["ask"]].deliverable == "Single-pass plan"

        # 6. drive.revised calls plan_revise ONCE.
        revise_calls.clear()
        rv = daemon.answer(
            {"kind": "drive.revised", "subject": "lane-a", "data": {"revise": {"items": [{"id": "a", "priority": 4}]}}}
        )
        assert "seq" in rv and revise_calls == [1] and daemon.state[st["tasks"]["a"]].priority == 4

        rebuilt = Log(tmp_path / "once.db").replay(rebuild=True)
        assert rebuilt.defects == {} and rebuilt[st["tasks"]["a"]].priority == 4
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_legacy_raw_drive_events_and_non_drive_rules_replay_and_rebuild_cleanly(tmp_path: Path) -> None:
    from cc_unichat import reduce as reduce_mod

    for kind in ("decide", "task", "task.updated", "tell", "lane.asked", "lane.stopped", "decision.undone", "page"):
        assert kind in reduce_mod.RULES

    db = tmp_path / "legacy_and_rules.db"
    log, state = Log(db), State()
    for at, kind, sub, data in (
        (1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10}),
        (2.0, "lane.configured", "lane-a", {"channel": "C1"}),
        (3.0, "lane.asked", "lane-a", {"text": "ordinary ask"}),
    ):
        state, _ = log.append(state, at, kind, sub, data)
    ask_id = "ask-3"
    state, _ = log.append(state, 4.0, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    state, _ = log.append(state, 5.0, "decide", ask_id, {"doc": ASKED})
    dec_id = "dec-5"
    state, _ = log.append(state, 5.5, "post.published", "post-5", {"ref": "C1/5.0"})
    state, _ = log.append(state, 6.0, "decision.answered", dec_id, {"answer": "a"})
    state, _ = log.append(state, 6.5, "post.published", "post-5", {"ref": "C1/5.0"})
    state, _ = log.append(state, 7.0, "run.ended", state["lane-a"].run, {"outcome": "ok"})
    state, _ = log.append(state, 1000.0, "deadline.fired", f"undo-{dec_id}", {"deadline": 6.0 + reduce_mod.UNDO_WINDOW})
    state, _ = log.append(state, 1000.5, "post.published", "post-5", {"ref": "C1/5.0"})

    # Non-drive decision.undone past window still raises PermissionError in applied() and is ignored in reduce/rebuild.
    late_undo = Event(state.seq + 1, 1001.0, "decision.undone", dec_id, {})
    with pytest.raises(PermissionError, match=reduce_mod.UNDO_PASSED):
        reduce_mod.applied(state, late_undo)
    state, _ = log.append(state, 1001.0, "decision.undone", dec_id, {})
    assert state[dec_id].answer == "a" and state.defects == {}

    # Direct raw invalid drive.started raises DriveError.
    with pytest.raises(drive.DriveError):
        reduce_mod.applied(state, Event(state.seq + 1, 1002.0, "drive.started", "lane-a", {"drive": {"bad": 1}}))

    # Legacy raw drive.started + legacy raw drive.revised (no "plan" key) replay cleanly alongside later stored plans.
    legacy_defn = {
        "deliverable": "Legacy raw drive",
        "items": [
            {
                "id": "w",
                "worker": "builder",
                "brief": "Work",
                "checks": [{"id": "c1", "command": "pytest"}],
            },
            {"id": "down", "worker": "builder", "brief": "Downstream", "after": ["w"]},
        ],
    }
    state, _ = log.append(state, 1002.0, "drive.started", ask_id, {"drive": legacy_defn})
    w_id, c_id, down_id = f"task-{state.seq}.w", f"task-{state.seq}.w.check.c1", f"task-{state.seq}.down"
    w_run = live_run(state, w_id)
    state, _ = log.append(
        state,
        1003.0,
        "drive.revised",
        ask_id,
        {"revise": {"items": [{"id": "extra", "worker": "find", "brief": "Extra", "after": ["w"]}]}},
    )
    extra_id = f"task-{w_id.split('.')[0].split('-')[1]}.extra"
    # Subsequent stored-plan revision on top of legacy history.
    stored_rev = drive.plan_revise(
        state.subjects, ask_id, {"items": [{"id": "down", "after": ["w", "extra"], "priority": 3}]}
    )
    state, _ = log.append(state, 1004.0, "drive.revised", ask_id, {"plan": stored_rev})

    # Ordinary task rules still reject gated drive nodes and editing drive node deps.
    with pytest.raises(PermissionError, match="gated by"):
        reduce_mod.applied(state, Event(state.seq + 1, 1005.0, "task", ask_id, {"brief": "x", "after": [w_id]}))
    with pytest.raises(PermissionError, match="cannot edit dependencies of drive node"):
        reduce_mod.applied(state, Event(state.seq + 1, 1005.0, "task.updated", w_id, {"after": []}))
    state, _ = log.append(state, 1005.0, "task", ask_id, {"brief": "ordinary after gate", "after": [c_id]})

    rebuilt = Log(db).replay(rebuild=True)
    assert rebuilt == state and rebuilt.defects == {}
    assert [r.id for r in rebuilt.of(Run) if r.about == w_id] == [w_run]
    assert rebuilt[down_id].after == (c_id, extra_id) and rebuilt[down_id].priority == 3
    log.db.close()


def test_crashed_and_thin_review_returns_to_worker_rechecks_and_reviews_afresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()
    defn = {
        "deliverable": "Multi-check item returned to worker on crashed or thin review",
        "items": [
            {
                "id": "impl",
                "worker": "builder",
                "brief": "Build feature",
                "criteria": [
                    {"text": "Lint clean", "check": "lint"},
                    {"text": "Tests green", "check": "unit"},
                    {"text": "Measured p99 reported"},
                ],
                "checks": [
                    {"id": "lint", "command": "ruff check cc_unichat"},
                    {"id": "unit", "command": "pytest -q tests/unit"},
                ],
                "max_rework": 2,
                "teardown": "td",
            },
            {"id": "ship", "worker": "rote", "brief": "Ship verified build", "after": ["impl"]},
            {"id": "td", "worker": "operator", "brief": "Destroy sandbox", "after": ["ship"]},
        ],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    w, c1, c2, rev, ship, td = (
        f"task-{s}.impl",
        f"task-{s}.impl.check.lint",
        f"task-{s}.impl.check.unit",
        f"task-{s}.impl.review",
        f"task-{s}.ship",
        f"task-{s}.td",
    )
    assert story.state[rev].role == "review"
    assert "verifier" not in hosts.PROFILES["role"] and "review" in hosts.PROFILES["role"]

    # Round 0: work + both checks pass, then review crashes -> reopens work AND both checks + review, starts ONLY work.
    story("run.ended", live_run(story.state, w), outcome="ok", result="artifact v0")
    story("run.ended", live_run(story.state, c1), outcome="ok", result="lint v0 ok")
    story("run.ended", live_run(story.state, c2), outcome="ok", result="unit v0 ok")
    eff_crash = story("run.ended", live_run(story.state, rev), outcome="failed", result="provider 503")
    assert [e.data["about"] for e in eff_crash if e.kind == "run.start"] == [w]
    assert story.state[w].open and story.state[w].needs["reworks"] == 1
    assert story.state[c1].open and story.state[c1].wait == until(w)
    assert story.state[c2].open and story.state[c2].wait == until(c1)
    assert story.state[rev].open and story.state[rev].wait == until(c2)
    assert not any(r.about in (ship, td) for r in story.state.of(Run))

    w_r1 = live_run(story.state, w)
    p_r1 = json.loads(run.prompt(story.state, {"run": w_r1, "about": w, "role": "builder"}).decode())["projection"]
    assert p_r1["rework"]["round"] == 1 and p_r1["rework"]["max_rework"] == 2
    assert p_r1["rework"]["failures"] == [
        {"id": "review", "kind": "review", "status": "error", "detail": "review failed: provider 503"}
    ]
    assert len(p_r1["rework"]["history"]) == 1 and p_r1["rework"]["history"][0]["round"] == 0

    # Round 1: new work checked in order (lint -> unit), then thin plain-text review returns to worker again.
    eff_w1 = story("run.ended", w_r1, outcome="ok", result="artifact v1")
    assert [e.data["about"] for e in eff_w1 if e.kind == "run.start"] == [c1]
    eff_c1 = story("run.ended", live_run(story.state, c1), outcome="ok", result="lint v1 ok")
    assert [e.data["about"] for e in eff_c1 if e.kind == "run.start"] == [c2]
    eff_c2 = story("run.ended", live_run(story.state, c2), outcome="ok", result="unit v1 ok")
    assert [e.data["about"] for e in eff_c2 if e.kind == "run.start"] == [rev]
    v_in1 = json.loads(
        run.prompt(story.state, {"run": live_run(story.state, rev), "about": rev, "role": "review"}).decode()
    )["projection"]
    assert "Measured p99 reported" in v_in1["subject"]["brief"]
    assert v_in1["evidence"][0]["result"] == "artifact v1"
    assert v_in1["evidence"][0]["checks"] == [
        {"id": "lint", "outcome": "ok", "result": "lint v1 ok"},
        {"id": "unit", "outcome": "ok", "result": "unit v1 ok"},
    ]

    eff_thin = story("run.ended", live_run(story.state, rev), outcome="ok", result="Looks good to me!")
    assert [e.data["about"] for e in eff_thin if e.kind == "run.start"] == [w]
    assert story.state[w].open and story.state[w].needs["reworks"] == 2
    assert story.state[c1].open and story.state[c2].open and story.state[rev].open
    w_r2 = live_run(story.state, w)
    p_r2 = json.loads(run.prompt(story.state, {"run": w_r2, "about": w, "role": "builder"}).decode())["projection"]
    assert p_r2["rework"]["failures"][0]["status"] == "missing_evidence"
    assert "c3" in p_r2["rework"]["failures"][0]["detail"]
    assert "Looks good to me!" in p_r2["rework"]["failures"][0]["detail"]
    assert len(p_r2["rework"]["history"]) == 2

    # Round 2: work + fresh checks + valid review verdict approves item and launches ship with v2 artifact.
    story("run.ended", w_r2, outcome="ok", result="artifact v2 p99=9ms")
    story("run.ended", live_run(story.state, c1), outcome="ok", result="lint v2 ok")
    story("run.ended", live_run(story.state, c2), outcome="ok", result="unit v2 ok")
    v_in2 = json.loads(
        run.prompt(story.state, {"run": live_run(story.state, rev), "about": rev, "role": "review"}).decode()
    )["projection"]
    assert v_in2["evidence"][0]["result"] == "artifact v2 p99=9ms"
    assert [c["result"] for c in v_in2["evidence"][0]["checks"]] == ["lint v2 ok", "unit v2 ok"]
    eff_pass = story(
        "run.ended", live_run(story.state, rev), outcome="ok", result=_verdict(True, "c3", "measured p99=9ms verified")
    )
    assert story.state[rev].outcome == "ok" and "verdict" not in story.state[rev].needs
    assert "measured p99=9ms verified" in (hosts.gate_result(story.state, story.state[rev]) or "")
    assert [e.data["about"] for e in eff_pass if e.kind == "run.start"] == [ship]
    ev_ship = hosts.dep_evidence(story.state, story.state[ship])
    assert ev_ship[0]["result"] == "artifact v2 p99=9ms" and ev_ship[0]["gate_outcome"] == "ok"
    assert dangling(story.state) == [] and stalled(story.state) == []

    # 2nd check failing also reopens 1st check so new work is checked from c1, not c2 concurrently with work.
    s_chk = setup_lane_story()
    s_chk("drive.started", "lane-a", drive=defn)
    sc = s_chk.state.seq
    cw, cc1, cc2, crev = (
        f"task-{sc}.impl",
        f"task-{sc}.impl.check.lint",
        f"task-{sc}.impl.check.unit",
        f"task-{sc}.impl.review",
    )
    s_chk("run.ended", live_run(s_chk.state, cw), outcome="ok", result="v0")
    s_chk("run.ended", live_run(s_chk.state, cc1), outcome="ok", result="lint ok")
    eff_c2f = s_chk("run.ended", live_run(s_chk.state, cc2), outcome="failed", result="unit failed")
    assert [e.data["about"] for e in eff_c2f if e.kind == "run.start"] == [cw]
    assert s_chk.state[cc1].open and s_chk.state[cc1].wait == until(cw)
    assert s_chk.state[cc2].open and s_chk.state[cc2].wait == until(cc1)
    assert s_chk.state[crev].open and s_chk.state[crev].wait == until(cc2)
    assert dangling(s_chk.state) == [] and stalled(s_chk.state) == []

    # Lost/unstarted review retries once without burning rework, then 2nd loss returns to worker; stopped never reworks.
    s_lost = setup_lane_story()
    s_lost(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Lost and stopped review handling",
            "items": [
                {"id": "a", "worker": "builder", "brief": "A", "criteria": [{"text": "Solid"}], "max_rework": 1},
                {"id": "b", "worker": "builder", "brief": "B", "criteria": [{"text": "Solid"}], "max_rework": 1},
            ],
        },
    )
    sl = s_lost.state.seq
    aw, ar, bw, br = f"task-{sl}.a", f"task-{sl}.a.review", f"task-{sl}.b", f"task-{sl}.b.review"
    s_lost("run.ended", live_run(s_lost.state, aw), outcome="ok", result="a0")
    ar1 = live_run(s_lost.state, ar)
    s_lost("run.started", ar1, stream="/s/ar1.jsonl", host="local")
    eff_l1 = s_lost("run.ended", ar1, outcome="lost", result="lost: no heartbeat")
    assert [e.data["about"] for e in eff_l1 if e.kind == "run.start"] == [ar]
    assert not s_lost.state[aw].open and s_lost.state[aw].needs["reworks"] == 0
    ar2 = live_run(s_lost.state, ar)
    s_lost("run.started", ar2, stream="/s/ar2.jsonl", host="local")
    eff_l2 = s_lost("run.ended", ar2, outcome="lost", result="lost: no heartbeat")
    assert [e.data["about"] for e in eff_l2 if e.kind == "run.start" and e.data["lane"] == "lane-a"] == [aw]
    assert s_lost.state[aw].open and s_lost.state[aw].needs["reworks"] == 1
    assert s_lost.state[aw].needs["failures"][0]["detail"] == "review lost: no heartbeat"
    # Round 1 fence resets lost/unstarted retry budget so 1st round-1 loss or unstarted retries review once.
    s_lost("run.ended", live_run(s_lost.state, aw), outcome="ok", result="a1")
    eff_r1_l1 = s_lost("run.ended", live_run(s_lost.state, ar), outcome="lost", result="lost: transient")
    assert [e.data["about"] for e in eff_r1_l1 if e.kind == "run.start" and e.data["lane"] == "lane-a"] == [ar]
    eff_r1_u1 = s_lost("run.ended", live_run(s_lost.state, ar), outcome="unstarted", result="unstarted: spawn error")
    assert [e.data["about"] for e in eff_r1_u1 if e.kind == "run.start" and e.data["lane"] == "lane-a"] == [ar]
    eff_r1_u2 = s_lost("run.ended", live_run(s_lost.state, ar), outcome="unstarted", result="unstarted: spawn error")
    assert s_lost.state[ar].outcome == "unstarted" and s_lost.state[ar].why == "unstarted: spawn error"
    assert not any(e.data["about"] == aw for e in eff_r1_u2 if e.kind == "run.start")
    # Explicitly stopped review never reworks worker.
    s_lost("run.ended", live_run(s_lost.state, bw), outcome="ok", result="b0")
    br_run = live_run(s_lost.state, br)
    s_lost("task.stopped", br, why="operator paused review")
    s_lost("run.ended", br_run, outcome="stopped", result="stopped: operator paused review")
    assert not s_lost.state[bw].open and s_lost.state[bw].needs["reworks"] == 0
    assert s_lost.state[br].outcome == "stopped"
    assert dangling(s_lost.state) == [] and stalled(s_lost.state) == []

    # Role mismatch on review returns actionable failure to worker without approving.
    s_role = setup_lane_story()
    s_role(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Role mismatch review",
            "items": [{"id": "m", "worker": "builder", "brief": "M", "criteria": [{"text": "Good"}], "max_rework": 1}],
        },
    )
    sm = s_role.state.seq
    mw, mr = f"task-{sm}.m", f"task-{sm}.m.review"
    s_role("run.ended", live_run(s_role.state, mw), outcome="ok", result="m0")
    mr_run = live_run(s_role.state, mr)
    s_role.state = s_role.state.put(replace(s_role.state[mr_run], role="builder"))
    eff_mm = s_role("run.ended", mr_run, outcome="ok", result=_verdict(True))
    assert [e.data["about"] for e in eff_mm if e.kind == "run.start"] == [mw]
    assert s_role.state[mw].open and s_role.state[mw].needs["reworks"] == 1
    assert "ran as builder, expected review" in s_role.state[mw].needs["failures"][0]["detail"]


@pytest.mark.parametrize(
    ("crit", "body", "expected_substr"),
    [
        ([{"id": "c1", "text": "x"}], "Looks good to me!", "Looks good to me!"),
        ([{"id": "c1", "text": "x"}], "", "empty review output"),
        ([{"id": "c1", "text": "x"}], None, "empty review output"),
        ([{"id": "c1", "text": "x"}], "```json:ccu-verdict\n{broken\n```", "missing verdict for c1"),
        (
            [{"id": "c1", "text": "x"}],
            f"{_verdict(True, 'c1', 'first block fake')}\n{_verdict(False, 'c1', 'second block real')}",
            "multiple verdict blocks",
        ),
        ([{"id": "c1", "text": "x"}], json.dumps({"reasons": ["measured 11ms p99"]}), "missing verdict for c1"),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"passed": True, "criteria": {"c1": {"passed": True, "evidence": "measured 11ms p99"}}}),
            "missing verdict for c1",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": True, "reasons": ["measured 11ms p99"]}),
            "invalid verdict True",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": 1, "reasons": ["measured 11ms p99"]}),
            "invalid verdict 1",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "ok", "reasons": ["measured 11ms p99"]}),
            "invalid verdict 'ok'",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": ["pass"], "reasons": ["measured 11ms p99"]}),
            "invalid verdict ['pass']",
        ),
        ([{"id": "c1", "text": "x"}], json.dumps({"verdict": "pass"}), "missing reasons for c1"),
        ([{"id": "c1", "text": "x"}], json.dumps({"verdict": "pass", "reasons": []}), "thin or missing reasons"),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "pass", "reasons": "measured 11ms p99"}),
            "thin or missing reasons",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "pass", "reasons": ["ok"]}),
            "thin or missing reasons",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "pass", "reasons": ["- -"]}),
            "thin or missing reasons",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "pass", "reasons": ["measured 11ms p99", "ok"]}),
            "thin or missing reasons",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "pass", "reasons": [["two", "words"]]}),
            "thin or missing reasons",
        ),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "fail", "reasons": ["unsafe rollback", "missing p99 numbers"]}),
            "unsafe rollback",
        ),
        ([], json.dumps({"verdict": "pass"}), "missing reasons for review"),
        ([], json.dumps({"verdict": "pass", "reasons": ["lgtm"]}), "thin or missing reasons"),
        ([], json.dumps({"verdict": "pass", "reasons": ["--- ---"]}), "thin or missing reasons"),
        (
            [{"id": "c1", "text": "x"}],
            json.dumps({"verdict": "fail", "reasons": [""]}),
            "review failed without reasons",
        ),
        ([{"id": "c1", "text": "x"}], json.dumps({"verdict": "fail"}), "review failed without reasons"),
    ],
)
def test_thin_malformed_and_contradictory_review_verdicts_never_pass(
    crit: list[dict[str, str]], body: str | None, expected_substr: str
) -> None:
    review_task = Task(
        id="task-1.x.review",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="Review x",
        role="review",
        needs={"node": "review", "criteria": crit},
    )
    ok, summary, fails = drive.evaluate_verdict(review_task, body)
    assert ok is False and fails and expected_substr in summary

    # Verify pass verdict with substantive reasons passes and preserves evidence (both prose+fence and raw JSON).
    empty_crit = replace(review_task, needs={"node": "review", "criteria": []})
    for fence in ("json:ccu-verdict", "ccu-verdict"):
        ok_c, sum_c, fails_c = drive.evaluate_verdict(
            empty_crit,
            f"Checked diff and tests.\n```{fence}\n"
            + json.dumps({"verdict": "pass", "reasons": ["verified checks and diff", "no regressions found"]})
            + "\n```",
        )
        assert ok_c is True and sum_c == "verified checks and diff; no regressions found" and fails_c == []
    # Verify fail verdict preserves every reason row for rework.
    ok_f, sum_f, fails_f = drive.evaluate_verdict(
        review_task, json.dumps({"verdict": "fail", "reasons": ["missing p99 numbers", "race on retry"]})
    )
    assert ok_f is False and sum_f == "missing p99 numbers; race on retry"
    assert [f["detail"] for f in fails_f] == ["missing p99 numbers", "race on retry"]


def test_review_rework_exhaustion_and_explicit_advisory_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    # 1. Blocking exhaustion (block_successors=True): rejects after max_rework, triggers teardown, blocks successor.
    s_blk = setup_lane_story()
    s_blk(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Blocking review exhaustion",
            "items": [
                {
                    "id": "exp",
                    "worker": "builder",
                    "brief": "Run experiment",
                    "criteria": [{"text": "Measured p99"}],
                    "max_rework": 1,
                    "teardown": "td",
                },
                {"id": "after_exp", "worker": "research", "brief": "Use result", "after": ["exp"]},
                {"id": "td", "worker": "operator", "brief": "Clean vm", "after": ["after_exp"]},
            ],
        },
    )
    sb = s_blk.state.seq
    ew, er, ea, etd = f"task-{sb}.exp", f"task-{sb}.exp.review", f"task-{sb}.after_exp", f"task-{sb}.td"
    s_blk("run.ended", live_run(s_blk.state, ew), outcome="ok", result="v0")
    s_blk("run.ended", live_run(s_blk.state, er), outcome="failed", result="crash 0")
    assert s_blk.state[ew].open and not any(r.about in (ea, etd) for r in s_blk.state.of(Run))
    s_blk("run.ended", live_run(s_blk.state, ew), outcome="ok", result="v1")
    er_r1 = live_run(s_blk.state, er)
    eff_ex = s_blk("run.ended", er_r1, outcome="ok", result="Looks good!")
    assert s_blk.state[er].outcome == "rejected" and "verdict" not in s_blk.state[er].needs
    assert "Looks good!" in (s_blk.state[er].why or "")
    assert len(s_blk.state[ew].needs["history"]) == 2
    assert any(e.kind == "run.start" and e.data["about"] == etd for e in eff_ex)
    assert not any(e.kind == "run.start" and e.data["about"] == ea for e in eff_ex)
    assert hosts.blocked_by(s_blk.state, s_blk.state[ea]) == {er: "rejected"}
    assert s_blk.state["lane-a"].run is not None
    ret_rej = run.returned(s_blk.state, Event(s_blk.state.seq, 1.0, "run.ended", er_r1, {"outcome": "ok"}))
    assert ret_rej["outcome"] == "rejected" and "work" not in ret_rej and "Looks good!" in ret_rej["why"]
    assert dangling(s_blk.state) == [] and stalled(s_blk.state) == []

    # 2. Explicit advisory (block_successors=False): reworks up to max_rework first, then completes as "advised"
    # (never "ok", never grants approval), unblocking downstream with gate_outcome="advised" and actionable reason.
    s_adv = setup_lane_story()
    s_adv(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Advisory rework then nonblocking advised outcome",
            "items": [
                {
                    "id": "adv",
                    "worker": "builder",
                    "brief": "Advisory item",
                    "criteria": [{"text": "Lint", "check": "c1"}, {"text": "Concise"}],
                    "checks": [{"id": "c1", "command": "ruff check"}],
                    "max_rework": 1,
                    "block_successors": False,
                },
                {"id": "down", "worker": "find", "brief": "Downstream of advisory", "after": ["adv"]},
                {
                    "id": "leaf",
                    "worker": "builder",
                    "brief": "Advisory leaf with max_rework 0",
                    "criteria": [{"text": "Solid"}],
                    "max_rework": 0,
                    "block_successors": False,
                },
            ],
        },
    )
    sa = s_adv.state.seq
    aw, ac, ar, adown = (
        f"task-{sa}.adv",
        f"task-{sa}.adv.check.c1",
        f"task-{sa}.adv.review",
        f"task-{sa}.down",
    )
    lw, lr = f"task-{sa}.leaf", f"task-{sa}.leaf.review"

    # Round 0: adv review crashes -> still reworks first because max_rework=1!
    s_adv("run.ended", live_run(s_adv.state, aw), outcome="ok", result="adv v0")
    s_adv("run.ended", live_run(s_adv.state, ac), outcome="ok", result="lint v0 ok")
    eff_ar0 = s_adv("run.ended", live_run(s_adv.state, ar), outcome="failed", result="timeout 0")
    assert [e.data["about"] for e in eff_ar0 if e.kind == "run.start"] == [aw]
    assert s_adv.state[aw].open and s_adv.state[aw].needs["reworks"] == 1
    assert not any(r.about == adown for r in s_adv.state.of(Run))

    # Round 1: adv check fails (exhausted!) -> advised (not ok), review starts and sees check outcome="advised".
    s_adv("run.ended", live_run(s_adv.state, aw), outcome="ok", result="adv v1")
    eff_ac1 = s_adv("run.ended", live_run(s_adv.state, ac), outcome="failed", result="E501 line length")
    assert s_adv.state[ac].outcome == "advised" and s_adv.state[ac].why == "E501 line length"
    assert [e.data["about"] for e in eff_ac1 if e.kind == "run.start"] == [ar]
    v_adv = json.loads(
        run.prompt(s_adv.state, {"run": live_run(s_adv.state, ar), "about": ar, "role": "review"}).decode()
    )["projection"]
    assert v_adv["evidence"][0]["checks"] == [{"id": "c1", "outcome": "advised", "result": "E501 line length"}]

    # Round 1: adv review returns thin output (exhausted!) -> advised (NEVER ok!), down starts with advised evidence.
    ar_r1 = live_run(s_adv.state, ar)
    eff_ar1 = s_adv("run.ended", ar_r1, outcome="ok", result="Looks good to me!")
    assert s_adv.state[ar].outcome == "advised" and "verdict" not in s_adv.state[ar].needs
    assert "advised" not in s_adv.state[ar].needs
    assert s_adv.state[aw].needs["failures"][0]["status"] == "missing_evidence"
    assert "Looks good to me!" in (s_adv.state[ar].why or "")
    assert [e.data["about"] for e in eff_ar1 if e.kind == "run.start"] == [adown]
    assert len(s_adv.state[aw].needs["history"]) == 3
    ev_down = hosts.dep_evidence(s_adv.state, s_adv.state[adown])
    assert ev_down[0]["result"] == "adv v1"
    assert ev_down[0]["gate"] == ar and ev_down[0]["gate_outcome"] == "advised"
    assert "missing verdict for c2" in ev_down[0]["gate_result"]

    # Advisory leaf (no downstream, max_rework=0) wakes coordinator with outcome="advised" and NO verified work doc.
    s_adv("run.ended", live_run(s_adv.state, lw), outcome="ok", result="leaf v0")
    lr_run = live_run(s_adv.state, lr)
    s_adv("run.ended", lr_run, outcome="failed", result="reviewer crashed")
    assert s_adv.state[lr].outcome == "advised" and "verdict" not in s_adv.state[lr].needs
    assert s_adv.state["lane-a"].run is not None
    ret_adv = run.returned(s_adv.state, Event(s_adv.state.seq, 1.0, "run.ended", lr_run, {"outcome": "failed"}))
    assert ret_adv["outcome"] == "advised" and "work" not in ret_adv and "reviewer crashed" in ret_adv["why"]
    assert dangling(s_adv.state) == [] and stalled(s_adv.state) == []


@pytest.mark.anyio
async def test_review_rework_replay_rebuild_no_stale_approval_or_duplicate_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "review_replay.db"
    daemon = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        pre_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
        pre_meta = daemon.log.db.execute("select key, value from state").fetchall()

        st = daemon.answer(
            {
                "kind": "drive.started",
                "subject": "lane-a",
                "data": {
                    "drive": {
                        "deliverable": "Replay-safe review rework",
                        "items": [
                            {
                                "id": "work",
                                "worker": "builder",
                                "brief": "Implement and measure",
                                "criteria": [
                                    {"text": "Lint", "check": "lint"},
                                    {"text": "Evidence present"},
                                ],
                                "checks": [{"id": "lint", "command": "ruff check"}],
                                "max_rework": 2,
                            },
                            {"id": "down", "worker": "rote", "brief": "Use verified work", "after": ["work"]},
                            {
                                "id": "revisable",
                                "worker": "builder",
                                "brief": "Approved then revised",
                                "criteria": [{"text": "V1 check"}],
                                "max_rework": 0,
                                "block_successors": False,
                            },
                        ],
                    }
                },
            }
        )
        ask_id = st["ask"]
        w, c1, rev, down = (
            st["tasks"]["work"],
            f"{st['tasks']['work']}.check.lint",
            f"{st['tasks']['work']}.review",
            st["tasks"]["down"],
        )
        rv_w, rv_r = st["tasks"]["revisable"], f"{st['tasks']['revisable']}.review"

        def assert_replay_clean() -> None:
            cur_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
            cur_meta = daemon.log.db.execute("select key, value from state").fetchall()
            with daemon.log.db:
                daemon.log.db.execute("delete from subjects")
                daemon.log.db.executemany("insert into subjects values(?,?,?)", pre_rows)
                daemon.log.db.execute("delete from state")
                daemon.log.db.executemany("insert into state values(?,?)", pre_meta)
            try:
                assert Log(db).replay() == daemon.state
                assert Log(db).replay(rebuild=True) == daemon.state
                assert daemon.state.defects == {}
            finally:
                with daemon.log.db:
                    daemon.log.db.execute("delete from subjects")
                    daemon.log.db.executemany("insert into subjects values(?,?,?)", cur_rows)
                    daemon.log.db.execute("delete from state")
                    daemon.log.db.executemany("insert into state values(?,?)", cur_meta)

        # Round 0: work -> lint -> review crashes; duplicate run.ended is a no-op; replay & daemon.started do not dupe.
        daemon.submit("run.ended", live_run(daemon.state, w), {"outcome": "ok", "result": "v0"})
        daemon.submit("run.ended", live_run(daemon.state, c1), {"outcome": "ok", "result": "lint 0"})
        rev_r0 = live_run(daemon.state, rev)
        daemon.submit("run.ended", rev_r0, {"outcome": "failed", "result": "crash 0"})
        w_r1 = live_run(daemon.state, w)
        daemon.submit("run.ended", rev_r0, {"outcome": "ok", "result": _verdict(True, "c2", "late duplicate approval")})
        assert [r.id for r in daemon.state.of(Run) if r.about == w] == [
            next(r.id for r in daemon.state.of(Run) if r.about == w and r.id != w_r1),
            w_r1,
        ]
        assert daemon.state[w].open and daemon.state[w].needs["reworks"] == 1
        assert daemon.state[rev].open and "verdict" not in daemon.state[rev].needs
        assert not any(r.about == down for r in daemon.state.of(Run))
        assert_replay_clean()

        # Simulate daemon restart mid-rework: zero duplicate runs launched.
        daemon.started()
        assert [r.id for r in daemon.state.live(Run) if r.about == w] == [w_r1]
        assert not any(r.about in (c1, rev, down) for r in daemon.state.live(Run))

        # Round 1: work -> lint -> thin review -> returns to worker; replay clean.
        daemon.submit("run.ended", w_r1, {"outcome": "ok", "result": "v1"})
        daemon.submit("run.ended", live_run(daemon.state, c1), {"outcome": "ok", "result": "lint 1"})
        daemon.submit("run.ended", live_run(daemon.state, rev), {"outcome": "ok", "result": '{"verdict": "pass"}'})
        w_r2 = live_run(daemon.state, w)
        assert daemon.state[w].needs["reworks"] == 2 and daemon.state[c1].open and daemon.state[rev].open
        assert_replay_clean()

        # Round 2: work -> lint -> passing review launches down ONCE with v2; exact 3 work/lint/review runs total.
        daemon.submit("run.ended", w_r2, {"outcome": "ok", "result": "v2 final"})
        daemon.submit("run.ended", live_run(daemon.state, c1), {"outcome": "ok", "result": "lint 2"})
        daemon.submit(
            "run.ended", live_run(daemon.state, rev), {"outcome": "ok", "result": _verdict(True, "c2", "v2 verified")}
        )
        assert len([r for r in daemon.state.of(Run) if r.about == w]) == 3
        assert len([r for r in daemon.state.of(Run) if r.about == c1]) == 3
        assert len([r for r in daemon.state.of(Run) if r.about == rev]) == 3
        assert len([r for r in daemon.state.of(Run) if r.about == down]) == 1
        assert hosts.dep_evidence(daemon.state, daemon.state[down])[0]["result"] == "v2 final"

        # Stale verdict cleared on revise reopen; late fenced approval ignored; advisory crash leaves no verdict.
        daemon.submit("run.ended", live_run(daemon.state, rv_w), {"outcome": "ok", "result": "rev v0"})
        daemon.submit(
            "run.ended", live_run(daemon.state, rv_r), {"outcome": "ok", "result": _verdict(True, "c1", "v1 approved")}
        )
        assert daemon.state[rv_r].outcome == "ok" and "verdict" not in daemon.state[rv_r].needs
        assert "v1 approved" in (hosts.gate_result(daemon.state, daemon.state[rv_r]) or "")
        rev_reply = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "revisable", "criteria": [{"text": "V2 stricter check"}]}]}},
            }
        )
        assert "seq" in rev_reply
        assert daemon.state[rv_r].open and "verdict" not in daemon.state[rv_r].needs
        assert hosts.gate_result(daemon.state, daemon.state[rv_r]) is None
        rv_r_live = live_run(daemon.state, rv_r)
        # Amending criteria while rv_r_live is running is accepted without interrupting rv_r_live; V3 runs next!
        rev_reply2 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "revisable", "criteria": [{"text": "V3 check"}]}]}},
            }
        )
        assert "seq" in rev_reply2
        assert daemon.state[rv_r_live].open and not hosts.run_fenced(daemon.state, daemon.state[rv_r_live])
        assert "V2 stricter check" in daemon.state[rv_r].brief and "pending" in daemon.state[rv_w].needs
        # Crashing rv_r_live (max_rework=0, block_successors=False) flushes V3 rather than settling on stale V2!
        daemon.submit("run.ended", rv_r_live, {"outcome": "failed", "result": "v2 review crash"})
        assert daemon.state[rv_r].open and "V3 check" in daemon.state[rv_r].brief
        assert "verdict" not in daemon.state[rv_r].needs and "advised" not in daemon.state[rv_r].needs
        rv_r_v3 = live_run(daemon.state, rv_r)
        assert rv_r_v3 != rv_r_live
        # Now crash rv_r_v3 under V3 -> advised with V3 failure reason, no stale verdict!
        daemon.submit("run.ended", rv_r_v3, {"outcome": "failed", "result": "v3 review crash"})
        assert daemon.state[rv_r].outcome == "advised" and "verdict" not in daemon.state[rv_r].needs
        assert "v3 review crash" in (daemon.state[rv_r].why or "")
        # Unrelated sibling revise does not reopen an advised review or duplicate its runs.
        rv_runs_before = len([r for r in daemon.state.of(Run) if r.about == rv_r])
        sib_rev = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "down", "priority": 5}]}},
            }
        )
        assert "seq" in sib_rev and not daemon.state[rv_r].open and daemon.state[rv_r].outcome == "advised"
        assert len([r for r in daemon.state.of(Run) if r.about == rv_r]) == rv_runs_before

        # Undo fencing also drops late passing review approval without approving or launching successor.
        daemon.submit("decide", ask_id, {"doc": ASKED})
        dec_id = f"dec-{daemon.state.seq}"
        rv_u = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {
                                "id": "u1",
                                "worker": "builder",
                                "brief": "After decision",
                                "after": [dec_id],
                                "criteria": [{"text": "Verified"}],
                            },
                            {"id": "u2", "worker": "rote", "brief": "After u1", "after": ["u1"]},
                        ]
                    }
                },
            }
        )
        u1, u1_r, u2 = rv_u["tasks"]["u1"], f"{rv_u['tasks']['u1']}.review", rv_u["tasks"]["u2"]
        daemon.submit("decision.answered", dec_id, {"answer": "Merge"})
        daemon.submit("run.ended", live_run(daemon.state, u1), {"outcome": "ok", "result": "u1 old"})
        u1_r_old = live_run(daemon.state, u1_r)
        daemon.submit("decision.undone", dec_id, {})
        assert hosts.run_fenced(daemon.state, daemon.state[u1_r_old])
        daemon.submit("run.ended", u1_r_old, {"outcome": "ok", "result": _verdict(True, "c1", "stale approval")})
        assert daemon.state[u1_r].open and "verdict" not in daemon.state[u1_r].needs
        assert not any(r.about == u2 for r in daemon.state.of(Run))
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        assert_replay_clean()
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_packaged_drive_schema_valid_invalid_start_check_revise_and_replay(tmp_path: Path) -> None:
    from jsonschema import Draft202012Validator

    Draft202012Validator.check_schema(drive.SCHEMA)
    for root in ("start", "revise"):
        Draft202012Validator.check_schema(drive.validator(root).schema)

    invalid_starts: list[tuple[str, Any, str]] = [
        ("non-object-none", None, "drive"),
        ("non-object-list", [], "drive"),
        ("empty-items", {"deliverable": "Empty", "items": []}, "items"),
        (
            "blank-deliverable",
            {"deliverable": "   ", "items": [{"id": "a", "worker": "builder", "brief": "A"}]},
            "deliverable",
        ),
        (
            "limits-null",
            {"deliverable": "x", "limits": None, "items": [{"id": "a", "worker": "builder", "brief": "A"}]},
            "limits",
        ),
        (
            "limits-workers-null",
            {
                "deliverable": "x",
                "limits": {"workers": None},
                "items": [{"id": "a", "worker": "builder", "brief": "A"}],
            },
            "limits.workers",
        ),
        (
            "bad-kind-name",
            {
                "deliverable": "x",
                "kinds": {"bad name": {"worker": "builder"}},
                "items": [{"id": "a", "worker": "builder", "brief": "A"}],
            },
            "kinds",
        ),
        (
            "empty-kind-spec",
            {"deliverable": "x", "kinds": {"k": {}}, "items": [{"id": "a", "worker": "builder", "brief": "A"}]},
            "kinds.k",
        ),
        (
            "null-kind-spec-on-start",
            {"deliverable": "x", "kinds": {"k": None}, "items": [{"id": "a", "worker": "builder", "brief": "A"}]},
            "kinds.k",
        ),
        (
            "all-null-kind-fields",
            {
                "deliverable": "x",
                "kinds": {"k": {"worker": None}},
                "items": [{"id": "a", "worker": "builder", "brief": "A"}],
            },
            "kinds.k",
        ),
        (
            "kind-verify-false",
            {
                "deliverable": "x",
                "kinds": {"k": {"worker": "builder", "verify": False}},
                "items": [{"id": "a", "kind": "k", "brief": "A"}],
            },
            "kinds.k",
        ),
        (
            "bad-item-id",
            {"deliverable": "x", "items": [{"id": "bad id", "worker": "builder", "brief": "A"}]},
            "items[0]",
        ),
        ("missing-brief", {"deliverable": "x", "items": [{"id": "a", "worker": "builder"}]}, "a"),
        ("blank-brief", {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "  "}]}, "a"),
        (
            "max-rework-too-high",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "max_rework": 6}]},
            "a",
        ),
        (
            "max-rework-bool",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "max_rework": True}]},
            "a",
        ),
        (
            "block-successors-str",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "block_successors": "yes"}]},
            "a",
        ),
        (
            "priority-null",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "priority": None}]},
            "a",
        ),
        (
            "priority-bool",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "priority": True}]},
            "a",
        ),
        (
            "verify-empty",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "verify": "  "}]},
            "a",
        ),
        (
            "eta-string",
            {"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "needs": {"eta": "20m"}}]},
            "a",
        ),
        (
            "eta-nan",
            {
                "deliverable": "x",
                "items": [{"id": "a", "worker": "builder", "brief": "A", "needs": {"eta": float("nan")}}],
            },
            "a",
        ),
        (
            "eta-inf",
            {
                "deliverable": "x",
                "items": [{"id": "a", "worker": "builder", "brief": "A", "needs": {"eta": float("inf")}}],
            },
            "a",
        ),
        (
            "bad-repo-pattern",
            {"deliverable": "x", "items": [{"id": "a", "worker": "implement", "repo": "bad", "brief": "A"}]},
            "a",
        ),
        (
            "bad-ref-pattern",
            {
                "deliverable": "x",
                "items": [{"id": "a", "worker": "job", "command": "ls", "ref": "bad ref", "brief": "A"}],
            },
            "a",
        ),
        (
            "duplicate-item-id",
            {
                "deliverable": "x",
                "items": [
                    {"id": "a", "worker": "builder", "brief": "A"},
                    {"id": "a", "worker": "builder", "brief": "B"},
                ],
            },
            "a",
        ),
        (
            "duplicate-check-id",
            {
                "deliverable": "x",
                "items": [
                    {
                        "id": "a",
                        "worker": "builder",
                        "brief": "A",
                        "checks": [{"id": "c1", "command": "echo 1"}, {"id": "c1", "command": "echo 2"}],
                    }
                ],
            },
            "a",
        ),
    ]
    for name, bad, loc in invalid_starts:
        with pytest.raises(drive.DriveError) as exc:
            drive.compile_drive(bad)
        assert any(i == loc and c == "schema" for i, c, _ in exc.value.issues), (name, exc.value.issues)

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "schema_lifecycle.db"
    daemon = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        start_doc = {
            "deliverable": "Schema-validated drive",
            "limits": {"workers": 3, "jobs": 2},
            "kinds": {
                "work": {"worker": "builder", "verify": True, "criteria": [{"text": "Measured"}]},
                "spare": {"worker": "find"},
            },
            "items": [
                {"id": "a", "kind": "work", "brief": "Run A"},
                {"id": "b", "kind": "work", "brief": "Run B", "after": ["a"]},
            ],
        }
        chk = daemon.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": start_doc}})
        assert chk["ok"] is True and chk["items"] == 2 and chk["worker_limit"] == 3
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": start_doc}})
        assert "seq" in st and set(st["tasks"]) == {"a", "b"}

        invalid_revises: list[tuple[str, Any, str]] = [
            ("non-object", "bad", "revise"),
            ("empty-object", {}, "revise"),
            ("unknown-top-key", {"bogus": 1}, "revise"),
            ("limits-local", {"limits": {"local": 2}}, "limits"),
            ("limits-local-null", {"limits": {"local": None}}, "limits"),
            ("limits-zero", {"limits": {"workers": 0}}, "limits.workers"),
            ("limits-bool", {"limits": {"jobs": True}}, "limits.jobs"),
            ("empty-kinds", {"kinds": {}}, "kinds"),
            ("empty-kind-spec", {"kinds": {"work": {}}}, "kinds.work"),
            ("bad-kind-name", {"kinds": {"bad name": {"worker": "find"}}}, "kinds"),
            ("kind-verify-false", {"kinds": {"work": {"verify": False}}}, "kinds.work"),
            ("kind-teardown-dict", {"kinds": {"work": {"teardown": {"item": "b"}}}}, "kinds.work"),
            ("new-kind-all-null", {"kinds": {"newk": {"worker": None}}}, "kinds.newk"),
            ("drop-non-str", {"drop": [123]}, "drop"),
            ("drop-blank", {"drop": [""]}, "drop"),
            ("item-verify-false", {"items": [{"id": "b", "verify": False}]}, "b"),
            ("item-brief-null", {"items": [{"id": "b", "brief": None}]}, "b"),
            ("item-priority-null", {"items": [{"id": "b", "priority": None}]}, "b"),
            ("item-reserved-needs", {"items": [{"id": "b", "needs": {"always_after": ["a"]}}]}, "b"),
            ("added-item-no-brief", {"items": [{"id": "c", "worker": "find"}]}, "c"),
            ("blank-deliverable", {"deliverable": "   "}, "deliverable"),
        ]
        seq_before, ev_before = daemon.state.seq, len(daemon.log.events())
        for name, bad_rev, loc in invalid_revises:
            reply = daemon.answer({"kind": "drive.revised", "subject": "lane-a", "data": {"revise": bad_rev}})
            assert "refused" in reply and f"[{loc}] (schema)" in reply["refused"], (name, reply)
        assert daemon.state.seq == seq_before and len(daemon.log.events()) == ev_before

        rv1 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-a",
                "data": {
                    "revise": {
                        "limits": None,
                        "kinds": {"spare": None},
                        "items": [
                            {
                                "id": "b",
                                "kind": None,
                                "worker": "find",
                                "after": None,
                                "criteria": None,
                                "verify": None,
                            },
                            {"id": "c", "worker": "find", "brief": "Extra step", "after": ["b"]},
                        ],
                    }
                },
            }
        )
        assert "seq" in rv1 and set(rv1["tasks"]) == {"a", "b", "c"}
        assert "spare" not in daemon.state[st["ask"]].kinds
        assert daemon.state[rv1["tasks"]["b"]].after == ()
        assert "limits" not in daemon.state[rv1["tasks"]["b"]].needs
        assert Log(db).replay() == daemon.state
        assert Log(db).replay(rebuild=True) == daemon.state
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_drive_schema_packaged_in_wheel_and_available_in_frozen_copy_offline(tmp_path: Path) -> None:
    import os
    import subprocess
    import sys
    import zipfile

    repo_root = Path(__file__).resolve().parent.parent
    dist = tmp_path / "dist"
    subprocess.run(
        ["uv", "build", "--wheel", "--offline", "--out-dir", str(dist)],
        cwd=repo_root,
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = list(dist.glob("cc_unichat-*.whl"))
    assert len(wheels) == 1
    schema_rel = "cc_unichat/drive.schema.json"
    source_schema = (repo_root / schema_rel).read_text()

    live = tmp_path / "tool"
    site = live / "lib/python3.13/site-packages"
    site.mkdir(parents=True)
    with zipfile.ZipFile(wheels[0]) as zf:
        names = set(zf.namelist())
        assert schema_rel in names
        assert zf.read(schema_rel).decode() == source_schema
        record_name = next(n for n in names if n.endswith(".dist-info/RECORD"))
        record_paths = {line.rsplit(",", 2)[0] for line in zf.read(record_name).decode().splitlines()}
        assert schema_rel in record_paths
        zf.extractall(site)

    (live / "bin").mkdir()
    (live / "uv-receipt.toml").write_text("[tool]\n")
    into = tmp_path / "installs"
    frozen = cli.freeze(live, into)
    assert frozen is not None
    frozen_site = frozen / "lib/python3.13/site-packages"
    assert (frozen_site / schema_rel).read_text() == source_schema

    # Removing drive.schema.json from live install breaks half-install freeze (RECORD check) but NOT the frozen copy.
    (site / schema_rel).unlink()
    with pytest.raises(cli.click.ClickException, match="still being installed"):
        cli.freeze(live, tmp_path / "half")

    probe = """
import json, sys
from importlib.resources import files
from pathlib import Path

frozen_site = Path(sys.argv[1]).resolve()
repo_root = Path(sys.argv[2]).resolve()
sys.path = [str(frozen_site)] + [p for p in sys.path if Path(p).resolve() != repo_root]

import cc_unichat.drive as drv
from cc_unichat.model import Lane, State

assert Path(drv.__file__).resolve().is_relative_to(frozen_site)
res = files("cc_unichat").joinpath("drive.schema.json")
assert Path(str(res)).resolve().is_relative_to(frozen_site)
assert res.read_text() == json.loads(sys.argv[3])

ok = drv.compile_drive({
    "deliverable": "Frozen check",
    "items": [{"id": "a", "worker": "builder", "brief": "Build A"}],
})
assert ok["first_generation"] == ["a"]

for bad, code, loc in (
    ({"deliverable": "x", "items": [{"id": "a", "worker": "builder", "brief": "A", "verify": False}]}, "schema", "a"),
    (
        {"deliverable": "x", "limits": {"local": 1}, "items": [{"id": "a", "worker": "builder", "brief": "A"}]},
        "schema",
        "limits",
    ),
):
    try:
        drv.compile_drive(bad)
    except drv.DriveError as err:
        assert any(i == loc and c == code for i, c, _ in err.issues), err.issues
    else:
        raise AssertionError(f"expected DriveError for {bad}")

st = State().put(Lane(id="lane-a", wait=None, channel="C1"))
try:
    drv.plan_revise(st.subjects, "lane-a", {"limits": {"local": 1}})
except drv.DriveError as err:
    assert any(i == "limits" and c == "schema" for i, c, _ in err.issues), err.issues
else:
    raise AssertionError("expected DriveError on revise")
print("FROZEN_OK")
"""
    env = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"}
    ran = subprocess.run(
        [sys.executable, "-P", "-c", probe, str(frozen_site), str(repo_root), json.dumps(source_schema)],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert ran.stdout.strip() == "FROZEN_OK"


@pytest.mark.anyio
async def test_ordinary_review_actual_launch_checkout_prompt_revision_fresh_context_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import subprocess

    from cc_unichat import changes
    from cc_unichat.changes import REPOS, Change, Repo

    bin_dir, capture, home = tmp_path / "bin", tmp_path / "capture", tmp_path / "home"
    for d in (bin_dir, capture, home):
        d.mkdir(parents=True)
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("CAPTURE_DIR", str(capture))
    (home / "log.db").touch()
    Log(home / "log.db").db.close()

    def git(*argv: str) -> str:
        res = subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *argv],
            check=True,
            capture_output=True,
            text=True,
        )
        return res.stdout.strip()

    # Build two real local repos: o/mono first, o/docs second (with a pinned non-HEAD branch pin-rev).
    clones: dict[str, Path] = {}
    pin_sha = ""
    for name in ("mono", "docs"):
        origin, clone, pusher = tmp_path / f"{name}.git", tmp_path / name, tmp_path / f"{name}-pusher"
        git("init", "-q", "--bare", str(origin))
        git("clone", "-q", str(origin), str(pusher))
        (pusher / "marker.txt").write_text(f"{name}-base\n")
        git("-C", str(pusher), "add", "marker.txt")
        git("-C", str(pusher), "commit", "-q", "-m", f"{name} base")
        git("-C", str(pusher), "push", "-q", "origin", "HEAD")
        if name == "docs":
            git("-C", str(origin), "config", "uploadpack.allowReachableSHA1InWant", "true")
            git("-C", str(pusher), "checkout", "-q", "-b", "pin-rev")
            (pusher / "marker.txt").write_text("docs-pinned-rev\n")
            git("-C", str(pusher), "add", "marker.txt")
            git("-C", str(pusher), "commit", "-q", "-m", "docs pinned revision")
            pin_sha = git("-C", str(pusher), "rev-parse", "HEAD")
            git("-C", str(pusher), "push", "-q", "origin", "pin-rev")
            git("-C", str(pusher), "checkout", "-q", "-")
            (pusher / "marker.txt").write_text("docs-main-latest\n")
            git("-C", str(pusher), "add", "marker.txt")
            git("-C", str(pusher), "commit", "-q", "-m", "docs main latest")
            git("-C", str(pusher), "push", "-q", "origin", "HEAD")
        git("clone", "-q", str(origin), str(clone))
        clones[name] = clone
        rules = "Docs repo review rule." if name == "docs" else ""
        monkeypatch.setitem(REPOS, f"o/{name}", Repo(f"o/{name}", {"rules": rules}, clone))

    fake_claude = bin_dir / "claude"
    fake_claude.write_text(
        """#!/bin/sh
tag="${CAPTURE_TAG}"
{ printf '%s' "$*" | tr '\\n' ' '; echo; } > "$CAPTURE_DIR/${tag}.argv"
prev=""
for arg; do
  [ "$prev" != "--append-system-prompt-file" ] || cp "$arg" "$CAPTURE_DIR/${tag}.system"
  prev=$arg
done
cat > "$CAPTURE_DIR/${tag}.stdin"
pwd -P > "$CAPTURE_DIR/${tag}.cwd"
git rev-parse HEAD > "$CAPTURE_DIR/${tag}.head" 2>/dev/null || true
cat marker.txt > "$CAPTURE_DIR/${tag}.marker" 2>/dev/null || true
(unset CLICOLOR_FORCE CLICOLOR; ls ..) > "$CAPTURE_DIR/${tag}.siblings"
cat "$FAKE_STREAM"
"""
    )
    fake_claude.chmod(0o755)
    monkeypatch.setattr(changes, "PRE_PUSH", changes.PRE_PUSH)

    async def launch_and_wait(
        state: State, eff: Effect, tag: str, result_text: str, session_id: str
    ) -> tuple[str, dict[str, Any]]:
        stream_src = tmp_path / f"{tag}-out.jsonl"
        rec = {
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "result": result_text,
            "session_id": session_id,
            "modelUsage": {"opus": {"inputTokens": 10, "outputTokens": 5, "costUSD": 0.05}},
        }
        stream_src.write_text(json.dumps(rec) + "\n")
        monkeypatch.setenv("FAKE_STREAM", str(stream_src))
        monkeypatch.setenv("CAPTURE_TAG", tag)
        kind, subj, started = await run.start(tag, eff, state)
        assert kind == "run.started", started
        stream_path = Path(started["stream"])
        for _ in range(200):
            if run.inspect_stream(stream_path)[3] is not None:
                break
            await asyncio.sleep(0.02)
        info = run.inspect_stream(stream_path)
        assert info[3] is not None, f"{tag} did not exit"
        ended = run.ended_from(state[subj], info, stream_path)
        assert ended is not None
        # Wait briefly for tidy() to finish removing the detached worktree.
        cwd_parent = Path((capture / f"{tag}.cwd").read_text().strip()).parent
        for _ in range(100):
            if not cwd_parent.exists():
                break
            await asyncio.sleep(0.02)
        assert not cwd_parent.exists()
        return subj, ended[2]

    # Case A: builder on o/docs with two checks, open PR head SHA, transcript on disk, and rework round 0 -> round 1.
    story = setup_lane_story()
    defn = {
        "deliverable": "Ordinary review with checkout and exact revision",
        "items": [
            {
                "id": "impl",
                "worker": "builder",
                "repo": "o/docs",
                "brief": "Update docs module",
                "criteria": [
                    {"text": "Lint clean", "check": "lint"},
                    {"text": "Unit green", "check": "unit"},
                    {"text": "Verify exact revision and diff"},
                ],
                "checks": [
                    {"id": "lint", "command": "ruff check"},
                    {"id": "unit", "command": "pytest -q"},
                ],
                "max_rework": 1,
            },
            {"id": "ship", "worker": "rote", "brief": "Ship verified change", "after": ["impl"]},
        ],
    }
    story("drive.started", "lane-a", drive=defn)
    s = story.state.seq
    w, c1, c2, rev, ship = (
        f"task-{s}.impl",
        f"task-{s}.impl.check.lint",
        f"task-{s}.impl.check.unit",
        f"task-{s}.impl.review",
        f"task-{s}.ship",
    )
    assert story.state[rev].repo == "o/docs" and "isolated" not in story.state[rev].needs

    # Write a real worker transcript JSONL file containing thinking/reasoning and tool calls.
    w_run0 = live_run(story.state, w)
    w_stream = home / "runs" / "w-r0.jsonl"
    w_stream.parent.mkdir(parents=True, exist_ok=True)
    w_stream.write_text(
        json.dumps(
            {
                "type": "assistant",
                "message": {
                    "content": [
                        {"type": "thinking", "thinking": "SECRET_THINKING_TRACE_ROUND_0"},
                        {"type": "tool_use", "id": "t1", "name": "Read", "input": {"path": "secret.py"}},
                    ]
                },
            }
        )
        + "\n"
    )
    pr_head = "a" * 40
    story.state = story.state.put(
        Change(
            id="o/docs#42",
            wait=OWNER,
            repo="o/docs",
            number=42,
            lane="lane-a",
            ask=story.state[w].ask,
            run=w_run0,
            head=pr_head,
            status="open",
            verdict="green",
            active=1.0,
        )
    )
    story("run.started", w_run0, host="local", stream=str(w_stream))
    story("run.alive", w_run0, progress="PRIVATE_WORKER_PROGRESS_R0")
    story("run.ended", w_run0, outcome="ok", result=f"Pushed branch feat/v0 at {pr_head} (PR o/docs#42)")
    story("run.ended", live_run(story.state, c1), outcome="ok", result="lint r0 ok")
    eff_rev0 = story("run.ended", live_run(story.state, c2), outcome="ok", result="unit r0 ok")
    start_rev0 = next(e for e in eff_rev0 if e.kind == "run.start" and e.data["about"] == rev)

    # Launch actual round-0 review via run.start and fail it so rework happens.
    fail_reply = (
        'Found missing test.\n```json:ccu-verdict\n{"verdict": "fail", "reasons": ["missing regression test"]}\n```'
    )
    rev_run0_id, rev_end0 = await launch_and_wait(story.state, start_rev0, "rev-r0", fail_reply, "sess-rev-0")
    argv0 = (capture / "rev-r0.argv").read_text()
    sys0 = (capture / "rev-r0.system").read_text()
    stdin0 = json.loads((capture / "rev-r0.stdin").read_text())
    assert "--resume" not in argv0 and "--model opus --effort high" in argv0
    assert run.config.text("roles/review.md").strip() in sys0
    assert run.config.text("roles/worker.md").strip() in sys0
    assert "Docs repo review rule." in sys0
    assert Path((capture / "rev-r0.cwd").read_text().strip()).name == "docs"
    assert (capture / "rev-r0.marker").read_text().strip() == "docs-main-latest"
    assert sorted((capture / "rev-r0.siblings").read_text().split()) == ["docs", "mono"]
    p0 = stdin0["projection"]
    assert "Verify exact revision and diff" in p0["subject"]["brief"]
    assert "json:ccu-verdict" in p0["subject"]["brief"]
    assert "earlier_runs" not in p0
    assert p0["evidence"][0]["result"] == f"Pushed branch feat/v0 at {pr_head} (PR o/docs#42)"
    assert p0["evidence"][0]["repo"] == "o/docs"
    assert p0["evidence"][0]["checks"] == [
        {"id": "lint", "outcome": "ok", "result": "lint r0 ok", "repo": "o/docs"},
        {"id": "unit", "outcome": "ok", "result": "unit r0 ok", "repo": "o/docs"},
    ]
    assert any(o["id"] == "o/docs#42" and o["head"] == pr_head for o in p0["open"])
    raw_stdin0 = json.dumps(stdin0)
    assert "SECRET_THINKING_TRACE_ROUND_0" not in raw_stdin0
    assert "PRIVATE_WORKER_PROGRESS_R0" not in raw_stdin0
    assert "w-r0.jsonl" not in raw_stdin0

    # End round-0 review -> reworks worker; round 1 runs within WARM window -> review MUST still be fresh (no --resume).
    story("run.ended", rev_run0_id, **rev_end0)
    assert story.state[w].open and story.state[w].needs["reworks"] == 1
    assert story.state[w].needs["failures"][0]["detail"] == "missing regression test"
    story("run.ended", live_run(story.state, w), outcome="ok", result="Pushed v1 with regression test")
    story("run.ended", live_run(story.state, c1), outcome="ok", result="lint r1 ok")
    eff_rev1 = story("run.ended", live_run(story.state, c2), outcome="ok", result="unit r1 ok")
    start_rev1 = next(e for e in eff_rev1 if e.kind == "run.start" and e.data["about"] == rev)

    pass_payload = json.dumps(
        {"verdict": "pass", "reasons": ["Verified regression test in o/docs checkout", "Both lint and unit passed"]}
    )
    pass_reply = f"All criteria verified.\n```json:ccu-verdict\n{pass_payload}\n```"
    rev_run1_id, rev_end1 = await launch_and_wait(story.state, start_rev1, "rev-r1", pass_reply, "sess-rev-1")
    argv1 = (capture / "rev-r1.argv").read_text()
    stdin1 = json.loads((capture / "rev-r1.stdin").read_text())
    assert "--resume" not in argv1 and "sess-rev-0" not in argv1
    p1 = stdin1["projection"]
    assert p1["earlier_runs"] == [{"run": rev_run0_id, "outcome": "ok", "result": fail_reply, "progress": None}]
    assert p1["evidence"][0]["result"] == "Pushed v1 with regression test"
    assert [c["result"] for c in p1["evidence"][0]["checks"]] == ["lint r1 ok", "unit r1 ok"]
    assert "lint r0 ok" not in json.dumps(p1["evidence"])
    eff_ship = story("run.ended", rev_run1_id, **rev_end1)
    assert story.state[rev].outcome == "ok" and "verdict" not in story.state[rev].needs
    assert "Verified regression test in o/docs checkout" in (hosts.gate_result(story.state, story.state[rev]) or "")
    assert [e.data["about"] for e in eff_ship if e.kind == "run.start"] == [ship]

    # Case B: job item with repo + exact commit SHA ref pins reviewer checkout AND dep_evidence to that exact revision.
    story_b = setup_lane_story()
    defn_b = {
        "deliverable": "Exact pinned revision review",
        "items": [
            {
                "id": "bench",
                "worker": "job",
                "command": "echo bench",
                "repo": "o/docs",
                "ref": pin_sha,
                "brief": "Run bench at exact commit",
                "verify": True,
            }
        ],
    }
    story_b("drive.started", "lane-a", drive=defn_b)
    sb = story_b.state.seq
    wb, revb = f"task-{sb}.bench", f"task-{sb}.bench.review"
    assert story_b.state[revb].repo == "o/docs" and story_b.state[revb].needs["ref"] == pin_sha
    eff_revb = story_b("run.ended", live_run(story_b.state, wb), outcome="ok", result="p99=8ms")
    start_revb = next(e for e in eff_revb if e.kind == "run.start" and e.data["about"] == revb)
    revb_id, revb_end = await launch_and_wait(story_b.state, start_revb, "rev-pin", pass_reply, "sess-pin")
    assert (capture / "rev-pin.head").read_text().strip() == pin_sha
    assert (capture / "rev-pin.marker").read_text().strip() == "docs-pinned-rev"
    pb = json.loads((capture / "rev-pin.stdin").read_text())["projection"]
    assert pb["evidence"][0]["repo"] == "o/docs" and pb["evidence"][0]["ref"] == pin_sha
    story_b("run.ended", revb_id, **revb_end)
    assert story_b.state[revb].outcome == "ok"

    for clone in clones.values():
        assert len(git("-C", str(clone), "worktree", "list").splitlines()) == 1


@pytest.mark.anyio
async def test_review_cursor_role_validates_repo_and_never_reuses_prior_agent_across_rework(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat.changes import REPOS, Repo

    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    # Preflight rejects verify="implement" without repo, while allowing it in a partial kind completed by item repo.
    bad_no_repo = {
        "deliverable": "Missing repo on Cursor reviewer",
        "items": [{"id": "a", "worker": "research", "brief": "A", "verify": "implement"}],
    }
    with pytest.raises(drive.DriveError) as exc:
        drive.compile_drive(bad_no_repo)
    assert any("--role implement needs --repo" in m for _, _, m in exc.value.issues)

    good_via_kind = {
        "deliverable": "Cursor reviewer via kind",
        "kinds": {"crev": {"verify": "implement"}},
        "items": [{"id": "a", "kind": "crev", "worker": "builder", "repo": "o/r", "brief": "A", "max_rework": 1}],
    }
    story = setup_lane_story()
    story("drive.started", "lane-a", drive=good_via_kind)
    s = story.state.seq
    w, rev = f"task-{s}.a", f"task-{s}.a.review"
    assert story.state[rev].role == "implement" and story.state[rev].repo == "o/r"

    monkeypatch.setitem(REPOS, "o/r", Repo("o/r", {"cursor_env": "app"}))
    calls: list[tuple[str, str]] = []

    class FakeCursor:
        async def create(
            self, text: str, *, model: Any, env: Any, name: str = "", agent_id: str = ""
        ) -> dict[str, Any]:
            calls.append(("create", agent_id))
            return {
                "agent": {"id": agent_id, "url": f"https://cursor.com/{agent_id}"},
                "run": {"id": f"cr-{len(calls)}"},
            }

        async def followup(self, aid: str, text: str, *, steer: bool = False) -> dict[str, Any]:
            calls.append(("followup", aid))
            raise AssertionError("review node must never reuse a prior Cursor agent")

    async def no_secrets(*, fresh: bool = False) -> list[str]:
        return []

    monkeypatch.setattr(run, "remember_secrets", no_secrets)
    monkeypatch.setattr(run, "cursor_client", lambda: FakeCursor())

    eff0 = story("run.ended", live_run(story.state, w), outcome="ok", result="v0")
    st0 = next(e for e in eff0 if e.kind == "run.start" and e.data["about"] == rev)
    k0, r0, d0 = await run.start("c0", st0, story.state)
    assert k0 == "run.started"
    aid0 = d0["host"].removeprefix("cursor:")
    story("run.started", r0, **d0)
    story("run.ended", r0, outcome="ok", session=aid0, result=_verdict(False, "c1", "needs fix"))

    eff1 = story("run.ended", live_run(story.state, w), outcome="ok", result="v1")
    st1 = next(e for e in eff1 if e.kind == "run.start" and e.data["about"] == rev)
    k1, r1, d1 = await run.start("c1", st1, story.state)
    assert k1 == "run.started"
    assert [c[0] for c in calls] == ["create", "create"] and calls[0][1] != calls[1][1]


def test_review_capacity_accounting_and_legacy_replay(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    Log(tmp_path / "log.db").db.close()

    # 1. Reviewer counts against lane agents pool (incl repo_caps), drive limits.workers, local cap, and spend.
    story = setup_lane_story(caps=5, job_caps=2)
    story(
        "budget.configured",
        spend.BUDGET,
        **(spend.DEFAULT | {"caps": 5, "job_caps": 2, "repo_caps": {"acme/app": {"agents": 2}}}),
    )
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Reviewer pool accounting",
            "limits": {"workers": 1},
            "items": [
                {"id": "a", "worker": "builder", "repo": "acme/app", "brief": "A", "criteria": [{"text": "Good"}]},
                {"id": "b", "worker": "builder", "repo": "acme/app", "brief": "B"},
            ],
        },
    )
    s = story.state.seq
    wa, ra, wb = f"task-{s}.a", f"task-{s}.a.review", f"task-{s}.b"
    assert story.state[ra].repo == "acme/app"
    assert hosts.pool_cap(story.state, story.state[ra], "agents") == 2
    # a finishes -> ra takes the drive's sole worker slot (limits.workers=1); b stays queued, NOT launched alongside ra.
    eff_a = story("run.ended", live_run(story.state, wa), outcome="ok", result="a done")
    assert [e.data["about"] for e in eff_a if e.kind == "run.start"] == [ra]
    assert not any(r.about == wb for r in story.state.live(Run))
    # Lane caps show ra in agents (1/5) and local (1/local), with 0 in jobs!
    caps_now = hosts.lane_caps(story.state, story.state["lane-a"])
    assert caps_now["agents"]["in_use"] == 1 and caps_now["jobs"]["in_use"] == 0 and caps_now["local"]["in_use"] == 1
    # Local cap applies to local review runs via spend.stopped without changing pool policy.
    monkeypatch.setitem(hosts.PROFILES["hosts"], "local", 1)
    story("task", story.state[wa].ask, brief="extra local review", role="review")
    extra_rev = f"task-{story.state.seq}"
    held_runs = [r for r in story.state.live(Run) if r.about == extra_rev and r.held is not None]
    assert len(held_runs) == 1 and spend.stopped(story.state, held_runs[0], story.at)[0] == "local"
    # Reviewer spend rolls up under role="review" in spend.summary.
    story("run.ended", live_run(story.state, ra), outcome="ok", dollars=1.25, result=_verdict(True))
    assert spend.summary(story.state, story.at)["by"]["role"]["review"] == 1.25

    # 2. Legacy persisted plan without repo/ref on review + legacy isolated=True flag replays cleanly without defects.
    db = tmp_path / "legacy_review.db"
    log = Log(db)
    try:
        st = State()
        st, _ = log.append(st, 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 5})
        st, _ = log.append(st, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
        legacy_plan = {
            "lane_id": "lane-a",
            "plans": [
                {
                    "ask_id": "ask-3",
                    "deliverable": "Legacy persisted review",
                    "items": [
                        {
                            "id": "r1",
                            "work_id": "task-3.r1",
                            "task": {
                                "brief": "Produce note",
                                "needs": {"item": "r1", "node": "work", "order": 0, "reworks": 0, "max_rework": 1},
                                "role": "research",
                                "priority": 0,
                                "repo": None,
                                "effort": None,
                                "group": None,
                                "advances": "",
                                "pick": "",
                            },
                            "review": {
                                "role": "review",
                                "criteria": [{"id": "c1", "text": "Includes measurement"}],
                                "fp": "0123456789abcdef",
                            },
                        }
                    ],
                }
            ],
        }
        st, _ = log.append(st, 3.0, "drive.started", "lane-a", {"plan": legacy_plan})
        st, _ = log.append(st, 4.0, "run.ended", live_run(st, "task-3.r1"), {"outcome": "ok", "result": "p99=7ms"})
        rev_task = st["task-3.r1.review"]
        assert "Includes measurement" in rev_task.brief and "isolated" not in rev_task.needs
        # Even if a pre-upgrade saved Task carries needs["isolated"]=True, prompt() still uses ordinary projection.
        legacy_state = st.put(replace(rev_task, needs={**rev_task.needs, "isolated": True}))
        p = json.loads(
            run.prompt(legacy_state, {"run": live_run(st, rev_task.id), "about": rev_task.id, "role": "review"})
        )
        assert "projection" in p and p["projection"]["evidence"][0]["result"] == "p99=7ms"
        st, _ = log.append(
            st,
            5.0,
            "run.ended",
            live_run(st, rev_task.id),
            {"outcome": "ok", "result": _verdict(True, "c1", "verified p99=7ms measurement")},
        )
        assert st[rev_task.id].outcome == "ok"
        assert Log(db).replay() == st and Log(db).replay(rebuild=True) == st and st.defects == {}
    finally:
        log.db.close()


@pytest.mark.anyio
async def test_live_amendments_during_work_check_review_queued_siblings_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Amendments during work/check/review never refuse or interrupt active rounds, update queued siblings
    immediately, never count stale evidence for new criteria, update reviewer briefs, and replay without compiling."""
    assert not hasattr(drive, "plan_children")
    monkeypatch.setattr(run, "HOME", tmp_path)
    stops: list[str] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.kind == "run.stop":
            stops.append(effect.data["run"])
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "log.db"
    daemon = Daemon(Log(db), execs, now=lambda: 200.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        pre_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
        pre_meta = daemon.log.db.execute("select key, value from state").fetchall()

        def assert_replay_without_compiler() -> None:
            cur_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
            cur_meta = daemon.log.db.execute("select key, value from state").fetchall()

            def forbidden(*args: Any, **kwargs: Any) -> Any:
                raise AssertionError("replay must not recompile or revalidate stored drive plans")

            with daemon.log.db:
                daemon.log.db.execute("delete from subjects")
                daemon.log.db.executemany("insert into subjects values(?,?,?)", pre_rows)
                daemon.log.db.execute("delete from state")
                daemon.log.db.executemany("insert into state values(?,?)", pre_meta)
            try:
                with monkeypatch.context() as mp:
                    for name in (
                        "compile_drive",
                        "plan_start",
                        "plan_revise",
                        "validate_schema",
                        "validate_fields",
                        "merge_kinds",
                    ):
                        mp.setattr(drive, name, forbidden)
                    mp.setattr(hosts, "valid_work", forbidden)
                    assert Log(db).replay() == daemon.state
                    assert Log(db).replay(rebuild=True) == daemon.state
                    assert daemon.state.defects == {}
            finally:
                with daemon.log.db:
                    daemon.log.db.execute("delete from subjects")
                    daemon.log.db.executemany("insert into subjects values(?,?,?)", cur_rows)
                    daemon.log.db.execute("delete from state")
                    daemon.log.db.executemany("insert into state values(?,?)", cur_meta)

        defn = {
            "deliverable": "Live amendments across work, check, review, and queued siblings",
            "limits": {"workers": 3, "jobs": 4},
            "kinds": {
                "impl": {
                    "worker": "builder",
                    "criteria": [{"text": "V1 check", "check": "c1"}, {"text": "V1 review criterion"}],
                    "checks": [{"id": "c1", "command": "echo v1"}],
                    "verify": True,
                    "max_rework": 2,
                }
            },
            "items": [
                {"id": "during_work", "kind": "impl", "brief": "Amend while work runs", "priority": 5},
                {"id": "during_check", "kind": "impl", "brief": "Amend while check runs", "priority": 4},
                {"id": "during_review", "kind": "impl", "brief": "Amend while review runs", "priority": 3},
                {"id": "pool_sib", "kind": "impl", "brief": "Pool-queued sibling", "priority": 1},
                {"id": "down_chk", "worker": "rote", "brief": "After during_check", "after": ["during_check"]},
                {"id": "down_rev", "worker": "rote", "brief": "After during_review", "after": ["during_review"]},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in st
        ask_id = st["ask"]
        dw, dc, dr, ps = (st["tasks"][k] for k in ("during_work", "during_check", "during_review", "pool_sib"))
        dchk, drev = st["tasks"]["down_chk"], st["tasks"]["down_rev"]
        # Deterministic dispatch respects workers=3: top 3 priorities launch; pool_sib stays queued.
        dw_r0, dc_r0, dr_r0 = live_run(daemon.state, dw), live_run(daemon.state, dc), live_run(daemon.state, dr)
        assert not any(r.about == ps for r in daemon.state.of(Run))

        # 1. During WORK running on during_work: amend directly -> no stop, children update to V2 immediately.
        rv_w = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {
                                "id": "during_work",
                                "criteria": [{"text": "W2 check", "check": "c1"}, {"text": "W2 reviewer proof"}],
                                "checks": [{"id": "c1", "command": "echo w2"}],
                            }
                        ]
                    }
                },
            }
        )
        assert "seq" in rv_w and stops == []
        assert daemon.state[dw_r0].open and not hosts.run_fenced(daemon.state, daemon.state[dw_r0])
        assert daemon.state[f"{dw}.check.c1"].needs["command"] == "echo w2"
        assert "W2 reviewer proof" in daemon.state[f"{dw}.review"].brief
        # Complete dc & dr work first (dc enters check on jobs pool; dr enters review on workers pool);
        # keep pool_sib queued by adding another higher-priority queued sibling after during_check.
        daemon.submit("run.ended", dw_r0, {"outcome": "ok", "result": "dw round 0"})
        # pool_sib takes the freed worker slot (dc, dr, pool_sib = 3/3 workers); finish dc work so a worker slot opens.
        ps_r0 = live_run(daemon.state, ps)
        daemon.submit("run.ended", dc_r0, {"outcome": "ok", "result": "dc v0"})
        dc_chk_r0 = live_run(daemon.state, f"{dc}.check.c1")
        # Now dw's w2 check fails -> rework round 1 launches immediately with W2 criteria & checks in prompt!
        daemon.submit("run.ended", live_run(daemon.state, f"{dw}.check.c1"), {"outcome": "failed", "result": "w2 fail"})
        dw_r1 = live_run(daemon.state, dw)
        dw_proj = json.loads(run.prompt(daemon.state, {"run": dw_r1, "about": dw, "role": "builder"}))["projection"]
        assert dw_proj["criteria"][1]["text"] == "W2 reviewer proof"
        assert dw_proj["checks"] == [{"id": "c1", "command": "echo w2", "host": "box"}]
        daemon.submit("run.ended", dw_r1, {"outcome": "ok", "result": "dw round 1"})
        daemon.submit("run.ended", live_run(daemon.state, f"{dw}.check.c1"), {"outcome": "ok", "result": "w2 ok"})
        dw_rev_run = live_run(daemon.state, f"{dw}.review")
        dw_rev_proj = json.loads(
            run.prompt(daemon.state, {"run": dw_rev_run, "about": f"{dw}.review", "role": "review"})
        )["projection"]
        assert "W2 reviewer proof" in dw_rev_proj["subject"]["brief"]
        assert "V1 review criterion" not in dw_rev_proj["subject"]["brief"]
        daemon.submit("run.ended", dw_rev_run, {"outcome": "ok", "result": _verdict(True, "c2", "w2 proof verified")})
        assert daemon.state[f"{dw}.review"].outcome == "ok"

        # Move during_review into RUNNING review; keep pool_sib running + add two queued siblings (pool & dep queued).
        daemon.submit("run.ended", dr_r0, {"outcome": "ok", "result": "dr v0"})
        daemon.submit("run.ended", live_run(daemon.state, f"{dr}.check.c1"), {"outcome": "ok", "result": "dr c1 v1"})
        dr_rev_r0 = live_run(daemon.state, f"{dr}.review")
        add_q = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "limits": {"workers": 2},
                        "items": [
                            {"id": "queued_pool", "kind": "impl", "brief": "Queued on worker cap", "priority": 0},
                            {
                                "id": "queued_next",
                                "kind": "impl",
                                "brief": "Queued sibling waiting on during_check",
                                "after": ["during_check"],
                            },
                        ],
                    }
                },
            }
        )
        assert "seq" in add_q and ps_r0 == live_run(daemon.state, ps)
        qp, qn = add_q["tasks"]["queued_pool"], add_q["tasks"]["queued_next"]
        assert not any(r.about in (qp, qn) for r in daemon.state.of(Run))

        # 2 & 3. Amend kind 'impl' while during_check.check.c1 AND during_review.review are BOTH RUNNING!
        rv_kind = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "kinds": {
                            "impl": {
                                "criteria": [{"text": "V2 check", "check": "c1"}, {"text": "V2 strict review"}],
                                "checks": [{"id": "c1", "command": "echo v2"}],
                            }
                        }
                    }
                },
            }
        )
        assert "seq" in rv_kind and rv_kind["ask"] == ask_id and stops == []
        assert daemon.state[ask_id].kinds["impl"]["checks"] == [{"command": "echo v2", "id": "c1"}]
        # Active check & active review are NOT interrupted and keep original V1 command/brief!
        assert daemon.state[dc_chk_r0].open and not hosts.run_fenced(daemon.state, daemon.state[dc_chk_r0])
        assert daemon.state[f"{dc}.check.c1"].needs["command"] == "echo v1"
        assert daemon.state[dr_rev_r0].open and not hosts.run_fenced(daemon.state, daemon.state[dr_rev_r0])
        assert "V1 review criterion" in daemon.state[f"{dr}.review"].brief
        # Both pool-queued and dep-queued siblings update IMMEDIATELY to V2 before ever starting!
        for sib_id in (qp, qn):
            assert daemon.state[f"{sib_id}.check.c1"].needs["command"] == "echo v2"
            assert "V2 strict review" in daemon.state[f"{sib_id}.review"].brief
            assert "V1 review criterion" not in daemon.state[f"{sib_id}.review"].brief
        assert_replay_without_compiler()

        # Raise workers limit back so newly unblocked checks/reviews/successors launch without slot waiting.
        assert "seq" in daemon.answer(
            {"kind": "drive.revised", "subject": ask_id, "data": {"revise": {"limits": {"workers": 6}}}}
        )
        # pool_sib & queued_pool both run; queued_pool starts with V2 criteria & checks in its round-0 prompt!
        qp_r0 = live_run(daemon.state, qp)
        qp_proj = json.loads(run.prompt(daemon.state, {"run": qp_r0, "about": qp, "role": "builder"}))["projection"]
        assert qp_proj["criteria"][1]["text"] == "V2 strict review"
        assert qp_proj["checks"] == [{"id": "c1", "command": "echo v2", "host": "box"}]

        # Case 2A: during_check's active V1 check PASSES -> stale V1 pass NOT counted; V2 check runs next!
        daemon.submit("run.ended", dc_chk_r0, {"outcome": "ok", "result": "v1 stale check pass"})
        assert daemon.state[f"{dc}.check.c1"].open and daemon.state[f"{dc}.check.c1"].needs["command"] == "echo v2"
        assert "V2 strict review" in daemon.state[f"{dc}.review"].brief
        assert not any(r.about in (f"{dc}.review", dchk, qn) for r in daemon.state.of(Run))
        dc_chk_r1 = live_run(daemon.state, f"{dc}.check.c1")
        assert dc_chk_r1 != dc_chk_r0
        daemon.submit("run.ended", dc_chk_r1, {"outcome": "ok", "result": "v2 fresh check pass"})
        dc_rev_r0 = live_run(daemon.state, f"{dc}.review")
        dc_rev_proj = json.loads(
            run.prompt(daemon.state, {"run": dc_rev_r0, "about": f"{dc}.review", "role": "review"})
        )["projection"]
        assert "V2 strict review" in dc_rev_proj["subject"]["brief"]
        assert dc_rev_proj["evidence"][0]["checks"] == [{"id": "c1", "outcome": "ok", "result": "v2 fresh check pass"}]
        daemon.submit("run.ended", dc_rev_r0, {"outcome": "ok", "result": _verdict(True, "c2", "v2 check & review ok")})
        assert any(r.about == dchk for r in daemon.state.of(Run))
        assert any(r.about == qn for r in daemon.state.of(Run))

        # Case 3A: during_review's active V1 review PASSES -> stale V1 verdict CLEARED, V2 check+review run!
        daemon.submit("run.ended", dr_rev_r0, {"outcome": "ok", "result": _verdict(True, "c2", "stale v1 approval")})
        assert daemon.state[f"{dr}.check.c1"].open and daemon.state[f"{dr}.check.c1"].needs["command"] == "echo v2"
        assert daemon.state[f"{dr}.review"].open and "verdict" not in daemon.state[f"{dr}.review"].needs
        assert hosts.gate_result(daemon.state, daemon.state[f"{dr}.review"]) is None
        assert "V2 strict review" in daemon.state[f"{dr}.review"].brief
        assert not any(r.about == drev for r in daemon.state.of(Run))
        daemon.submit("run.ended", live_run(daemon.state, f"{dr}.check.c1"), {"outcome": "ok", "result": "dr c1 v2 ok"})
        dr_rev_r1 = live_run(daemon.state, f"{dr}.review")
        assert dr_rev_r1 != dr_rev_r0
        dr_rev_proj = json.loads(
            run.prompt(daemon.state, {"run": dr_rev_r1, "about": f"{dr}.review", "role": "review"})
        )["projection"]
        assert "V2 strict review" in dr_rev_proj["subject"]["brief"]
        assert "V1 review criterion" not in dr_rev_proj["subject"]["brief"]
        assert dr_rev_proj["evidence"][0]["checks"] == [{"id": "c1", "outcome": "ok", "result": "dr c1 v2 ok"}]
        daemon.submit("run.ended", dr_rev_r1, {"outcome": "ok", "result": _verdict(True, "c2", "dr v2 verified")})
        assert any(r.about == drev for r in daemon.state.of(Run))
        assert "verdict" not in daemon.state[f"{dr}.review"].needs
        drev_ev = hosts.dep_evidence(daemon.state, daemon.state[drev])[0]
        assert "dr v2 verified" in drev_ev["gate_result"] and "stale v1 approval" not in drev_ev["gate_result"]

        # Case 3B: Amend queued_next during its check -> check FAILS -> rework round 1 uses amended criteria!
        daemon.submit("run.ended", live_run(daemon.state, qn), {"outcome": "ok", "result": "qn v0"})
        qn_chk_r0 = live_run(daemon.state, f"{qn}.check.c1")
        rv_qn = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {
                                "id": "queued_next",
                                "criteria": [{"text": "V3 check", "check": "c1"}, {"text": "V3 final review"}],
                                "checks": [{"id": "c1", "command": "echo v3"}],
                            }
                        ]
                    }
                },
            }
        )
        assert "seq" in rv_qn and stops == [] and daemon.state[qn_chk_r0].open
        daemon.submit("run.ended", qn_chk_r0, {"outcome": "failed", "result": "v2 check failed"})
        qn_w_r1 = live_run(daemon.state, qn)
        assert daemon.state[qn].needs["reworks"] == 1
        assert daemon.state[f"{qn}.check.c1"].needs["command"] == "echo v3"
        assert "V3 final review" in daemon.state[f"{qn}.review"].brief
        qn_proj = json.loads(run.prompt(daemon.state, {"run": qn_w_r1, "about": qn, "role": "builder"}))["projection"]
        assert qn_proj["checks"] == [{"id": "c1", "command": "echo v3", "host": "box"}]
        assert qn_proj["criteria"][1]["text"] == "V3 final review"

        # Case 3C: Amend queued_pool during its review -> review FAILS -> rework round 1 uses V4 criteria & brief!
        daemon.submit("run.ended", qp_r0, {"outcome": "ok", "result": "qp v0"})
        daemon.submit("run.ended", live_run(daemon.state, f"{qp}.check.c1"), {"outcome": "ok", "result": "qp c1 ok"})
        qp_rev_r0 = live_run(daemon.state, f"{qp}.review")
        rv_qp = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {
                                "id": "queued_pool",
                                "criteria": [{"text": "V4 check", "check": "c1"}, {"text": "V4 rework review"}],
                                "checks": [{"id": "c1", "command": "echo v4"}],
                            }
                        ]
                    }
                },
            }
        )
        assert "seq" in rv_qp and stops == [] and daemon.state[qp_rev_r0].open
        assert "V2 strict review" in daemon.state[f"{qp}.review"].brief
        daemon.submit("run.ended", qp_rev_r0, {"outcome": "ok", "result": _verdict(False, "c2", "v2 proof missing")})
        qp_w_r1 = live_run(daemon.state, qp)
        assert daemon.state[qp].needs["reworks"] == 1
        assert daemon.state[f"{qp}.check.c1"].needs["command"] == "echo v4"
        assert "V4 rework review" in daemon.state[f"{qp}.review"].brief
        daemon.submit("run.ended", qp_w_r1, {"outcome": "ok", "result": "qp v1 fixed"})
        daemon.submit("run.ended", live_run(daemon.state, f"{qp}.check.c1"), {"outcome": "ok", "result": "v4 ok"})
        qp_rev_r1 = live_run(daemon.state, f"{qp}.review")
        qp_rev_proj = json.loads(
            run.prompt(daemon.state, {"run": qp_rev_r1, "about": f"{qp}.review", "role": "review"})
        )["projection"]
        assert "V4 rework review" in qp_rev_proj["subject"]["brief"]
        assert "V2 strict review" not in qp_rev_proj["subject"]["brief"]
        assert qp_rev_proj["evidence"][0]["checks"] == [{"id": "c1", "outcome": "ok", "result": "v4 ok"}]
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        assert_replay_without_compiler()
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_deferred_gate_rewiring_removal_teardown_advisory_undo_and_graph_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deferred revisions preserve gate rewiring, teardown always_after, gate removal, revert to original,
    lost-retry flush, undo mid-review flush, and invalid graph refusals without dangling waits."""
    monkeypatch.setattr(run, "HOME", tmp_path)
    stops: list[str] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.kind == "run.stop":
            stops.append(effect.data["run"])
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "log.db"
    daemon = Daemon(Log(db), execs, now=lambda: 300.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive with decision"})
        ask_id = f"ask-{daemon.state.seq}"
        daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
        daemon.submit("decide", ask_id, {"doc": ASKED})
        dec_id = f"dec-{daemon.state.seq}"
        daemon.submit("decision.answered", dec_id, {"answer": "Merge"})

        st = daemon.answer(
            {
                "kind": "drive.started",
                "subject": ask_id,
                "data": {
                    "drive": {
                        "deliverable": "Gate rewiring, removal, teardown, undo, and graph refusals",
                        "items": [
                            {
                                "id": "exp",
                                "worker": "builder",
                                "brief": "Resource owner",
                                "checks": [{"id": "c1", "command": "echo c1"}],
                                "teardown": "td",
                            },
                            {"id": "td", "worker": "operator", "brief": "Cleanup vm-a", "after": ["exp"]},
                            {
                                "id": "strip",
                                "worker": "builder",
                                "brief": "Checks removed while running",
                                "checks": [{"id": "s1", "command": "echo s1"}],
                            },
                            {"id": "after_strip", "worker": "rote", "brief": "After strip", "after": ["strip"]},
                            {
                                "id": "strip_ok",
                                "worker": "builder",
                                "brief": "Checks removed while running, completes ok",
                                "checks": [{"id": "s2", "command": "echo s2"}],
                            },
                            {
                                "id": "after_strip_ok",
                                "worker": "rote",
                                "brief": "After strip_ok",
                                "after": ["strip_ok"],
                            },
                            {
                                "id": "revertable",
                                "worker": "builder",
                                "brief": "Amended then reverted",
                                "criteria": [{"text": "Orig criterion"}],
                            },
                            {
                                "id": "undone",
                                "worker": "builder",
                                "brief": "After decision",
                                "after": [dec_id],
                                "criteria": [{"text": "U1 criterion"}],
                            },
                        ],
                    }
                },
            }
        )
        assert "seq" in st
        exp, td = st["tasks"]["exp"], st["tasks"]["td"]
        strip, after_strip = st["tasks"]["strip"], st["tasks"]["after_strip"]
        strip_ok, after_strip_ok = st["tasks"]["strip_ok"], st["tasks"]["after_strip_ok"]
        rev_item, undone = st["tasks"]["revertable"], st["tasks"]["undone"]

        # Move all 5 items into running check / review!
        for tid in (exp, strip, strip_ok, rev_item, undone):
            daemon.submit("run.ended", live_run(daemon.state, tid), {"outcome": "ok", "result": f"{tid} ok"})
        exp_c1_run = live_run(daemon.state, f"{exp}.check.c1")
        strip_s1_run = live_run(daemon.state, f"{strip}.check.s1")
        strip_s2_run = live_run(daemon.state, f"{strip_ok}.check.s2")
        rev_r0 = live_run(daemon.state, f"{rev_item}.review")
        undone_r0 = live_run(daemon.state, f"{undone}.review")

        # 1. Replace exp's check c1 -> c2 AND add new downstream d_new after exp while c1 is running!
        r1 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {"id": "exp", "checks": [{"id": "c2", "command": "echo c2"}]},
                            {"id": "d_new", "worker": "rote", "brief": "Added during deferral", "after": ["exp"]},
                        ]
                    }
                },
            }
        )
        assert "seq" in r1 and stops == [] and daemon.state[exp_c1_run].open
        d_new = r1["tasks"]["d_new"]
        # While c1 runs, d_new and td depend on active gate exp.check.c1 (never missing exp.check.c2!).
        assert daemon.state[d_new].after == (f"{exp}.check.c1",)
        assert daemon.state[td].after == (f"{exp}.check.c1",)
        assert daemon.state[td].needs["always_after"] == [f"{exp}.check.c1"]
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Invalid graph refusals STILL hold while checks/reviews are running (incl dotted ID & cycle!).
        for bad_rev, want in (
            ({"items": [{"id": "exp.check.c2", "worker": "builder", "brief": "dotted"}]}, "schema"),
            ({"drop": ["td"]}, "missing_teardown"),
            ({"items": [{"id": "d_new", "after": ["exp", "td"]}, {"id": "td", "after": ["exp", "d_new"]}]}, "cycle"),
            ({"items": [{"id": "exp", "worker": "find"}]}, "started"),
            ({"items": [{"id": "d_new", "after": ["nonexistent"]}]}, "unknown_endpoint"),
        ):
            bad = daemon.answer({"kind": "drive.revised", "subject": ask_id, "data": {"revise": bad_rev}})
            assert "refused" in bad and want in bad["refused"], (bad_rev, bad)
        # Existing non-child subject at pending check id also refuses with collision while c1 runs.
        saved_state = daemon.state
        daemon.state = daemon.state.put(Task(id=f"{exp}.check.c3", wait=None, ask=ask_id, lane="lane-a", brief="stray"))
        col = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "exp", "checks": [{"id": "c3", "command": "echo c3"}]}]}},
            }
        )
        assert "refused" in col and "(collision)" in col["refused"]
        daemon.state = saved_state

        # Complete exp.check.c1 -> flushes pending: c2 created, d_new & td (incl always_after) rewired to c2!
        daemon.submit("run.ended", exp_c1_run, {"outcome": "ok", "result": "c1 ok"})
        assert daemon.state[f"{exp}.check.c2"].open
        assert daemon.state[d_new].after == (f"{exp}.check.c2",)
        assert daemon.state[td].after == (f"{exp}.check.c2",)
        assert daemon.state[td].needs["always_after"] == [f"{exp}.check.c2"]
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []
        # Fail c2 across reworks -> exp rejected -> td STILL runs via rewired always_after!
        for _ in range(3):
            daemon.submit("run.ended", live_run(daemon.state, f"{exp}.check.c2"), {"outcome": "failed", "result": "no"})
            if daemon.state[exp].open:
                daemon.submit("run.ended", live_run(daemon.state, exp), {"outcome": "ok", "result": "retry"})
        assert daemon.state[f"{exp}.check.c2"].outcome == "rejected"
        assert any(r.about == td for r in daemon.state.of(Run))
        assert not any(r.about == d_new for r in daemon.state.of(Run))

        # 2. Remove ALL checks on strip (lost try 1) & strip_ok (ok) while running -> gates advance to work!
        r2 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "strip", "checks": []}, {"id": "strip_ok", "checks": []}]}},
            }
        )
        assert "seq" in r2 and stops == [] and daemon.state[strip_s1_run].open and daemon.state[strip_s2_run].open
        daemon.submit("run.ended", strip_s1_run, {"outcome": "lost", "result": "lost try 1"})
        assert daemon.state[f"{strip}.check.s1"].outcome == "superseded"
        assert daemon.state[after_strip].after == (strip,)
        assert any(r.about == after_strip for r in daemon.state.of(Run))
        daemon.submit("run.ended", strip_s2_run, {"outcome": "ok", "result": "s2 ok"})
        assert daemon.state[after_strip_ok].after == (strip_ok,)
        assert any(r.about == after_strip_ok for r in daemon.state.of(Run))
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # 3. Amend revertable V1 -> V2 -> back to V1 while review runs -> pending clears, V1 pass counts!
        assert "seq" in daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "revertable", "criteria": [{"text": "Temp V2"}]}]}},
            }
        )
        assert "pending" in daemon.state[rev_item].needs
        assert "seq" in daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "revertable", "criteria": [{"text": "Orig criterion"}]}]}},
            }
        )
        assert "pending" not in daemon.state[rev_item].needs and daemon.state[rev_r0].open
        daemon.submit("run.ended", rev_r0, {"outcome": "ok", "result": _verdict(True, "c1", "orig verified")})
        assert daemon.state[f"{rev_item}.review"].outcome == "ok"
        assert "verdict" not in daemon.state[f"{rev_item}.review"].needs
        assert "orig verified" in (hosts.gate_result(daemon.state, daemon.state[f"{rev_item}.review"]) or "")

        # 4. Amend undone while review runs, then decision.undone -> decision.answered flushes U2 before re-launch!
        assert "seq" in daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "undone", "criteria": [{"text": "U2 updated criterion"}]}]}},
            }
        )
        assert "pending" in daemon.state[undone].needs and daemon.state[undone_r0].open
        daemon.submit("decision.undone", dec_id, {})
        assert hosts.run_fenced(daemon.state, daemon.state[undone_r0])
        daemon.submit("decision.answered", dec_id, {"answer": "Merge"})
        assert "pending" not in daemon.state[undone].needs
        assert "U2 updated criterion" in daemon.state[f"{undone}.review"].brief
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # 5. Stopping a lane while an item has a pending amendment never revives children when the run finishes!
        daemon.submit("lane.configured", "lane-stop", {"channel": "C2"})
        st2 = daemon.answer(
            {
                "kind": "drive.started",
                "subject": "lane-stop",
                "data": {
                    "drive": {
                        "deliverable": "Stopped lane with pending amendment",
                        "items": [
                            {
                                "id": "s1",
                                "worker": "builder",
                                "brief": "Stop mid-check",
                                "checks": [{"id": "chk", "command": "echo v1"}],
                            }
                        ],
                    }
                },
            }
        )
        s1 = st2["tasks"]["s1"]
        daemon.submit("run.ended", live_run(daemon.state, s1), {"outcome": "ok", "result": "s1 ok"})
        s1_chk_run = live_run(daemon.state, f"{s1}.check.chk")
        assert "seq" in daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-stop",
                "data": {"revise": {"items": [{"id": "s1", "checks": [{"id": "chk", "command": "echo v2"}]}]}},
            }
        )
        assert "pending" in daemon.state[s1].needs
        assert "seq" in daemon.answer({"kind": "lane.stopped", "subject": "lane-stop", "data": {"why": "done"}})
        daemon.submit("run.ended", s1_chk_run, {"outcome": "stopped", "result": "stopped: done"})
        assert not daemon.state[f"{s1}.check.chk"].open and daemon.state[f"{s1}.check.chk"].outcome == "stopped"
        assert not any(t.lane == "lane-stop" for t in daemon.state.live(Task))
        assert Log(db).replay() == daemon.state and Log(db).replay(rebuild=True) == daemon.state
        assert daemon.state.defects == {"host.lost:box": 1}
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


@pytest.mark.anyio
async def test_drive_local_kinds_simultaneous_same_name_revision_overrides_prompts_and_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Simultaneous drives keep same-name kinds isolated, avoid repeated criteria in prompts, drop stale_upstreams,
    enforce atomic invalid-last refusal, honor effective overrides and pending amendments, and replay cleanly."""
    monkeypatch.setattr(run, "HOME", tmp_path)
    stops: list[str] = []

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        if effect.kind == "run.stop":
            stops.append(effect.data["run"])
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "local_kinds.db"
    daemon = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive one"})
        ask1 = f"ask-{daemon.state.seq}"
        daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive two"})
        ask2 = f"ask-{daemon.state.seq}"
        daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
        daemon.submit("lane.asked", "lane-a", {"text": "Drive three"})
        ask3 = f"ask-{daemon.state.seq}"
        daemon.submit("run.ended", daemon.state["lane-a"].run, {"outcome": "ok"})
        daemon.submit("task", ask3, {"brief": "Ordinary non-drive task", "needs": {"custom": "keep-me"}})
        ordinary_task = f"task-{daemon.state.seq}"
        pre_rows = daemon.log.db.execute("select id, kind, data from subjects").fetchall()
        pre_meta = daemon.log.db.execute("select key, value from state").fetchall()

        assert not hasattr(daemon.state["lane-a"], "kinds")
        assert "stale_upstreams" not in drive.RUNTIME_NEEDS

        d1_crit1, d1_over_crit, d2_crit1 = "D1-UNIQUE-CRIT-V1", "D1-OVERRIDE-ONLY", "D2-UNIQUE-CRIT-V1"
        d1_def = {
            "deliverable": "Drive 1 deliverable",
            "kinds": {
                "research": {
                    "worker": "research",
                    "criteria": [{"text": "D1 check green", "check": "c1"}, {"text": d1_crit1}],
                    "checks": [{"id": "c1", "command": "echo d1-v1"}],
                    "max_rework": 1,
                },
                "unused": {"worker": "find"},
            },
            "items": [
                {"id": "r1", "kind": "research", "brief": "D1 inherits research"},
                {
                    "id": "r_over",
                    "kind": "research",
                    "worker": "builder",
                    "brief": "D1 overrides criteria and worker",
                    "criteria": [{"text": d1_over_crit}],
                    "checks": [],
                },
                {
                    "id": "r_clear",
                    "kind": "research",
                    "brief": "D1 clears criteria and checks",
                    "criteria": None,
                    "checks": [],
                    "verify": None,
                },
                {
                    "id": "done_dep",
                    "worker": "find",
                    "brief": "Will close before fence_dependents",
                    "after": ["r_over"],
                },
            ],
        }
        d2_def = {
            "deliverable": "Drive 2 deliverable",
            "kinds": {
                "research": {
                    "worker": "find",
                    "criteria": [{"text": d2_crit1}],
                    "max_rework": 3,
                },
                "unused": {"worker": "builder"},
                "shielded": {"worker": "find"},
            },
            "items": [
                {
                    "id": "r1",
                    "kind": "research",
                    "brief": "D2 own research item",
                },
                {
                    "id": "r_shield",
                    "kind": "shielded",
                    "worker": "builder",
                    "brief": "D2 overrides worker so kind worker edit allowed",
                },
                {"id": "r_wait", "kind": "shielded", "brief": "D2 unstarted shielded item", "after": ["r1"]},
            ],
        }
        st1 = daemon.answer({"kind": "drive.started", "subject": ask1, "data": {"drive": d1_def}})
        st2 = daemon.answer({"kind": "drive.started", "subject": ask2, "data": {"drive": d2_def}})
        assert "seq" in st1 and "seq" in st2
        assert daemon.state[ask1].kinds["research"]["worker"] == "research"
        assert daemon.state[ask2].kinds["research"]["worker"] == "find"
        assert "revision" not in daemon.state[ask1].kinds["research"]
        assert "kind" not in daemon.state[st1["tasks"]["r1"]].needs

        # Third drive cannot inherit 'research' from ask1 or ask2; lane-level and no-drive kind revisions are refused.
        no_inherit = daemon.answer(
            {
                "kind": "drive.started",
                "subject": ask3,
                "data": {
                    "drive": {"deliverable": "No inherit", "items": [{"id": "x", "kind": "research", "brief": "X"}]}
                },
            }
        )
        assert "refused" in no_inherit and "unknown kind 'research'" in no_inherit["refused"]
        ambig = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": "lane-a",
                "data": {"revise": {"kinds": {"research": {"criteria": [{"text": "Ambiguous"}]}}}},
            }
        )
        assert "refused" in ambig and "has multiple active drives" in ambig["refused"]
        no_drv = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask3,
                "data": {"revise": {"kinds": {"k": {"worker": "find"}}}},
            }
        )
        assert "refused" in no_drv and "has no drive" in no_drv["refused"]

        # Prompt checks: criteria appear ONCE per drive prompt, zero cross-drive leakage, non-drive needs preserved.
        d1_r1, d1_over, d1_clear, d1_dep = (st1["tasks"][k] for k in ("r1", "r_over", "r_clear", "done_dep"))
        d2_r1, d2_shield, d2_wait = (st2["tasks"][k] for k in ("r1", "r_shield", "r_wait"))
        p_d1 = run.prompt(
            daemon.state, {"run": live_run(daemon.state, d1_r1), "about": d1_r1, "role": "research"}
        ).decode()
        p_d1_over = run.prompt(
            daemon.state, {"run": live_run(daemon.state, d1_over), "about": d1_over, "role": "builder"}
        ).decode()
        p_d2 = run.prompt(daemon.state, {"run": live_run(daemon.state, d2_r1), "about": d2_r1, "role": "find"}).decode()
        p_ord = json.loads(
            run.prompt(
                daemon.state, {"run": live_run(daemon.state, ordinary_task), "about": ordinary_task, "role": "builder"}
            ).decode()
        )
        assert p_ord["projection"]["subject"]["needs"] == {"custom": "keep-me"}
        assert p_d1.count(d1_crit1) == 1 and d2_crit1 not in p_d1 and d1_over_crit not in p_d1
        assert p_d1_over.count(d1_over_crit) == 1 and d1_crit1 not in p_d1_over and d2_crit1 not in p_d1_over
        assert p_d2.count(d2_crit1) == 1 and d1_crit1 not in p_d2 and d1_over_crit not in p_d2
        for raw_p in (p_d1, p_d1_over, p_d2):
            proj = json.loads(raw_p)["projection"]
            assert not (set(proj["subject"]["needs"]) & {"criteria", "spec", "pending"})
            assert all("kinds" not in row for row in proj["lineage"])

        # Complete d1_r1 work -> check -> review, and d2_r1 work -> review, and inspect BOTH review prompts!
        daemon.submit("run.ended", live_run(daemon.state, d1_r1), {"outcome": "ok", "result": "d1 work ok"})
        d1_chk_r0 = live_run(daemon.state, f"{d1_r1}.check.c1")
        daemon.submit("run.ended", live_run(daemon.state, d2_r1), {"outcome": "ok", "result": "d2 work ok"})
        d2_rev_r0 = live_run(daemon.state, f"{d2_r1}.review")
        p_d2_rev = run.prompt(daemon.state, {"run": d2_rev_r0, "about": f"{d2_r1}.review", "role": "review"}).decode()
        assert p_d2_rev.count(d2_crit1) == 1 and d1_crit1 not in p_d2_rev and d1_over_crit not in p_d2_rev
        d2_rev_proj = json.loads(p_d2_rev)["projection"]
        assert "criteria" not in d2_rev_proj["subject"]["needs"]
        assert all("kinds" not in row for row in d2_rev_proj["lineage"])

        # Effective override guard: ask1 refuses editing 'worker' via 'research' (d1_r1 inherits it);
        # ask2 allows deleting its own 'unused' kind without affecting ask1's 'unused', and allows editing
        # d1_r1's kind criteria while d1_chk_r0 is running (pending amendment) without touching ask2!
        bad_w = daemon.answer(
            {"kind": "drive.revised", "subject": ask1, "data": {"revise": {"kinds": {"research": {"worker": "find"}}}}}
        )
        assert "refused" in bad_w and "(started)" in bad_w["refused"]
        assert "started item 'r1' cannot edit worker" in bad_w["refused"]

        # Atomic invalid-last refusal with valid kind edit + valid item edit + invalid last item: zero state change!
        seq0, ev0, st0 = daemon.state.seq, len(daemon.log.events()), daemon.state
        bad_last = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask1,
                "data": {
                    "revise": {
                        "kinds": {"research": {"criteria": [{"text": "Should not land"}]}},
                        "items": [
                            {"id": "r1", "priority": 9},
                            {"id": "bad_last", "worker": "implement", "brief": "Missing repo"},
                        ],
                    }
                },
            }
        )
        assert "refused" in bad_last
        assert daemon.state.seq == seq0 and len(daemon.log.events()) == ev0 and daemon.state == st0

        # Revise ask1's 'research' while d1_chk_r0 runs and delete ask1's 'unused': pending on d1_r1, ask2 untouched!
        d1_crit2 = "D1-UNIQUE-CRIT-V2"
        rv1 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask1,
                "data": {
                    "revise": {
                        "kinds": {
                            "unused": None,
                            "research": {
                                "criteria": [{"text": "D1 check v2", "check": "c1"}, {"text": d1_crit2}],
                                "checks": [{"id": "c1", "command": "echo d1-v2"}],
                            },
                        }
                    }
                },
            }
        )
        assert "seq" in rv1 and stops == []
        assert "unused" not in daemon.state[ask1].kinds and "unused" in daemon.state[ask2].kinds
        assert daemon.state[d1_chk_r0].open and "pending" in daemon.state[d1_r1].needs
        assert daemon.state[d1_over].needs["criteria"] == [{"id": "c1", "text": d1_over_crit}]
        assert "criteria" not in daemon.state[d1_clear].needs
        assert daemon.state[ask2].kinds["research"]["criteria"] == [{"text": d2_crit1}]
        assert daemon.state[d2_rev_r0].open and d2_crit1 in daemon.state[f"{d2_r1}.review"].brief

        # Finish d1_chk_r0 -> pending V2 check flushes, runs, passes -> V2 review prompt has ONLY d1_crit2 once!
        daemon.submit("run.ended", d1_chk_r0, {"outcome": "ok", "result": "v1 stale"})
        assert "pending" not in daemon.state[d1_r1].needs
        daemon.submit("run.ended", live_run(daemon.state, f"{d1_r1}.check.c1"), {"outcome": "ok", "result": "v2 ok"})
        d1_rev_r0 = live_run(daemon.state, f"{d1_r1}.review")
        p_d1_rev = run.prompt(daemon.state, {"run": d1_rev_r0, "about": f"{d1_r1}.review", "role": "review"}).decode()
        assert p_d1_rev.count(d1_crit2) == 1 and d1_crit1 not in p_d1_rev and d2_crit1 not in p_d1_rev

        # Rework fencing + prompt check: failing d1_rev_r0 reworks d1_r1 with d1_crit2 appearing ONCE!
        daemon.submit("run.ended", d1_rev_r0, {"outcome": "ok", "result": _verdict(False, "c2", "missing p99")})
        d1_r1_rw = live_run(daemon.state, d1_r1)
        p_d1_rw = run.prompt(daemon.state, {"run": d1_r1_rw, "about": d1_r1, "role": "research"}).decode()
        assert p_d1_rw.count(d1_crit2) == 1 and d1_crit1 not in p_d1_rw and d2_crit1 not in p_d1_rw
        assert not (set(json.loads(p_d1_rw)["projection"]["subject"]["needs"]) & {"criteria", "spec", "pending"})

        # Close d1_over -> review -> d1_dep finishes; then revise d1_over criteria to verify NO stale_upstreams written!
        daemon.submit("run.ended", live_run(daemon.state, d1_over), {"outcome": "ok", "result": "over ok"})
        daemon.submit(
            "run.ended",
            live_run(daemon.state, f"{d1_over}.review"),
            {"outcome": "ok", "result": _verdict(True, "c1", "over verified")},
        )
        daemon.submit("run.ended", live_run(daemon.state, d1_dep), {"outcome": "ok", "result": "dep done"})
        assert not daemon.state[d1_dep].open
        rv_over = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask1,
                "data": {"revise": {"items": [{"id": "r_over", "criteria": [{"text": "D1-OVER-V2"}]}]}},
            }
        )
        assert "seq" in rv_over and "stale_upstreams" not in daemon.state[d1_dep].needs

        # Revising ask2: started r_shield overrides worker so editing shielded.worker succeeds and updates r_wait;
        # revising ask2.research leaves ask1.research untouched!
        rv2 = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask2,
                "data": {
                    "revise": {
                        "kinds": {
                            "research": {"criteria": [{"text": "D2-UNIQUE-CRIT-V2"}]},
                            "shielded": {"worker": "research"},
                        }
                    }
                },
            }
        )
        assert "seq" in rv2 and stops == []
        assert daemon.state[d2_shield].role == "builder" and daemon.state[d2_wait].role == "research"
        assert daemon.state[ask2].kinds["research"]["criteria"] == [{"text": "D2-UNIQUE-CRIT-V2"}]
        assert daemon.state[ask1].kinds["research"]["criteria"] == [
            {"check": "c1", "text": "D1 check v2"},
            {"text": d1_crit2},
        ]
        # Detaching ask2's last item from 'shielded' and deleting 'shielded' in one revision succeeds cleanly!
        rv2_del = daemon.answer(
            {
                "kind": "drive.revised",
                "subject": ask2,
                "data": {
                    "revise": {
                        "kinds": {"unused": None},
                        "items": [{"id": "r_wait", "kind": None, "worker": "find"}],
                    }
                },
            }
        )
        assert "seq" in rv2_del and "unused" not in daemon.state[ask2].kinds and daemon.state[d2_wait].role == "find"
        assert dangling(daemon.state) == [] and stalled(daemon.state) == []

        # Roll back saved subjects/state and verify BOTH tail-fold and rebuild replay cleanly with compiler disabled!
        expected = daemon.state
        with daemon.log.db:
            daemon.log.db.execute("delete from subjects")
            daemon.log.db.executemany("insert into subjects values(?,?,?)", pre_rows)
            daemon.log.db.execute("delete from state")
            daemon.log.db.executemany("insert into state values(?,?)", pre_meta)

        def forbidden(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("stored drive plan must replay without recompiling")

        with monkeypatch.context() as mp:
            for attr in (
                "validator",
                "validate_schema",
                "compile_drive",
                "validate_fields",
                "merge_kinds",
                "plan_start",
                "plan_revise",
            ):
                mp.setattr(drive, attr, forbidden)
            mp.setattr(hosts, "valid_work", forbidden)
            replayed = Log(db).replay()
            rebuilt = Log(db).replay(rebuild=True)
            assert replayed == expected and replayed.defects == {}
            assert rebuilt == expected and rebuilt.defects == {}
            assert rebuilt[ask1].kinds != rebuilt[ask2].kinds
            assert rebuilt[ask1].kinds["research"]["worker"] == "research"
            assert rebuilt[ask2].kinds["research"]["worker"] == "find"
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*list(daemon.running), return_exceptions=True)
        if daemon.timer:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_teardown_only_translation_nested_shared_failures_cycles_and_revision() -> None:
    # 1. Direct teardown WITHOUT explicit after translates to always_after on owner's final gate (even on failure).
    s1 = setup_lane_story(caps=10, job_caps=10)
    defn_direct = {
        "deliverable": "Direct teardown without explicit after",
        "items": [
            {
                "id": "exp",
                "worker": "builder",
                "brief": "Run VM",
                "checks": [{"id": "c1", "command": "pytest"}],
                "verify": True,
                "max_rework": 0,
                "teardown": "td",
            },
            {"id": "td", "worker": "operator", "brief": "Destroy VM"},
        ],
    }
    s1("drive.started", "lane-a", drive=defn_direct)
    seq1 = s1.state.seq
    exp, exp_c1, exp_r, td = (
        f"task-{seq1}.exp",
        f"task-{seq1}.exp.check.c1",
        f"task-{seq1}.exp.review",
        f"task-{seq1}.td",
    )
    assert s1.state[td].after == (exp_r,) and s1.state[td].needs["always_after"] == [exp_r]
    assert not any(r.about == td for r in s1.state.of(Run))
    s1("run.ended", live_run(s1.state, exp), outcome="ok", result="built")
    eff_fail = s1("run.ended", live_run(s1.state, exp_c1), outcome="failed", result="bench crash")
    assert s1.state[exp_c1].outcome == "rejected" and s1.state[exp_r].outcome == "rejected"
    assert any(e.kind == "run.start" and e.data["about"] == td for e in eff_fail)
    assert dangling(s1.state) == [] and stalled(s1.state) == []

    # 2. Nested teardown (outer -> inner -> td_inner -> td_outer, td_inner omits explicit after):
    #    (a) outer ok, inner fails -> td_inner runs FIRST while td_outer waits; td_inner fails -> td_outer STILL runs!
    nested = {
        "deliverable": "Nested teardown ordering through failures",
        "items": [
            {"id": "outer", "worker": "builder", "brief": "Create VPC", "teardown": "td_outer"},
            {"id": "inner", "worker": "builder", "brief": "Create VM", "after": ["outer"], "teardown": "td_inner"},
            {
                "id": "td_inner",
                "worker": "operator",
                "brief": "Destroy VM",
                "checks": [{"id": "gone", "command": "echo gone"}],
            },
            {"id": "td_outer", "worker": "operator", "brief": "Destroy VPC", "after": ["td_inner"]},
        ],
    }
    s2 = setup_lane_story(caps=10, job_caps=10)
    s2("drive.started", "lane-a", drive=nested)
    seq2 = s2.state.seq
    outer, inner = f"task-{seq2}.outer", f"task-{seq2}.inner"
    td_in, td_in_c, td_out = f"task-{seq2}.td_inner", f"task-{seq2}.td_inner.check.gone", f"task-{seq2}.td_outer"
    assert s2.state[td_in].after == (inner,) and s2.state[td_in].needs["always_after"] == [inner]
    assert set(s2.state[td_out].after) == {outer, td_in_c}
    assert set(s2.state[td_out].needs["always_after"]) == {outer, td_in_c}
    s2("run.ended", live_run(s2.state, outer), outcome="ok", result="vpc up")
    eff_in_fail = s2("run.ended", live_run(s2.state, inner), outcome="failed", result="vm crash")
    assert [e.data["about"] for e in eff_in_fail if e.kind == "run.start" and e.data["role"] != "owner"] == [td_in]
    assert not any(r.about == td_out for r in s2.state.of(Run))
    # Even if td_inner itself FAILS, td_outer MUST still run afterwards (never leak outer)!
    eff_td_in_fail = s2("run.ended", live_run(s2.state, td_in), outcome="failed", result="vm destroy err")
    assert s2.state[td_in_c].outcome == "failed"
    assert any(e.kind == "run.start" and e.data["about"] == td_out for e in eff_td_in_fail)
    assert dangling(s2.state) == [] and stalled(s2.state) == []

    #    (b) outer FAILS before inner starts -> td_inner STILL runs FIRST while td_outer waits (incl td_inner check)!
    s3 = setup_lane_story(caps=10, job_caps=10)
    s3("drive.started", "lane-a", drive=nested)
    seq3 = s3.state.seq
    o3, ti3, tic3, to3 = (
        f"task-{seq3}.outer",
        f"task-{seq3}.td_inner",
        f"task-{seq3}.td_inner.check.gone",
        f"task-{seq3}.td_outer",
    )
    eff_o_fail = s3("run.ended", live_run(s3.state, o3), outcome="failed", result="vpc partial fail")
    assert [e.data["about"] for e in eff_o_fail if e.kind == "run.start" and e.data["role"] != "owner"] == [ti3]
    assert not any(r.about == to3 for r in s3.state.of(Run))
    eff_ti_ok = s3("run.ended", live_run(s3.state, ti3), outcome="ok", result="vm cleaned")
    assert [e.data["about"] for e in eff_ti_ok if e.kind == "run.start"] == [tic3]
    assert not any(r.about == to3 for r in s3.state.of(Run))
    eff_tic_ok = s3("run.ended", live_run(s3.state, tic3), outcome="ok", result="verified gone")
    assert any(e.kind == "run.start" and e.data["about"] == to3 for e in eff_tic_ok)
    assert dangling(s3.state) == [] and stalled(s3.state) == []

    # 3. Shared teardown with diamond join: exp1 fails while exp2 still runs -> td MUST wait for exp2!
    shared = {
        "deliverable": "Shared teardown diamond",
        "items": [
            {"id": "exp1", "worker": "builder", "brief": "Run 1", "teardown": "td"},
            {"id": "exp2", "worker": "builder", "brief": "Run 2", "teardown": "td"},
            {"id": "join", "worker": "research", "brief": "Join", "after": ["exp1", "exp2"]},
            {"id": "td", "worker": "operator", "brief": "Clean shared", "after": ["join"]},
            {"id": "sib", "worker": "builder", "brief": "Unrelated sibling"},
        ],
    }
    s4 = setup_lane_story(caps=10, job_caps=10)
    s4("drive.started", "lane-a", drive=shared)
    seq4 = s4.state.seq
    e1, e2, jn, td4, sib4 = (f"task-{seq4}.{k}" for k in ("exp1", "exp2", "join", "td", "sib"))
    assert set(s4.state[td4].after) == {e1, e2, jn}
    assert set(s4.state[td4].needs["always_after"]) == {e1, e2, jn}
    # Adding a third owner to still-unstarted shared td via revise succeeds and wires td to wait on it too.
    s4(
        "drive.revised",
        "lane-a",
        revise={"items": [{"id": "exp3", "worker": "builder", "brief": "Run 3", "teardown": "td"}]},
    )
    e3 = f"task-{seq4}.exp3"
    assert e3 in s4.state[td4].after and e3 in s4.state[td4].needs["always_after"]
    # Fail exp1 while exp2 and exp3 still run -> td MUST NOT launch early!
    s4("run.ended", live_run(s4.state, e1), outcome="failed", result="boom 1")
    assert not any(r.about == td4 for r in s4.state.of(Run))
    s4("run.ended", live_run(s4.state, e2), outcome="ok", result="ok 2")
    assert not any(r.about == td4 for r in s4.state.of(Run))
    eff_e3 = s4("run.ended", live_run(s4.state, e3), outcome="failed", result="boom 3")
    assert any(e.kind == "run.start" and e.data["about"] == td4 for e in eff_e3)
    # Once td has started, adding a new owner targeting td MUST be refused with (started)!
    err_started = refuse_revise(
        s4.state, "lane-a", {"items": [{"id": "exp4", "worker": "builder", "brief": "Late owner", "teardown": "td"}]}
    )
    assert err_started and "(started)" in err_started
    # Fail td -> benign sibling revise STILL works with dead td; new owner targeting dead td refused!
    s4("run.ended", live_run(s4.state, td4), outcome="failed", result="td failed")
    s4("drive.revised", "lane-a", revise={"items": [{"id": "sib", "priority": 4}]})
    assert s4.state[sib4].priority == 4
    err_dead_td = refuse_revise(
        s4.state, "lane-a", {"items": [{"id": "exp5", "worker": "builder", "brief": "Dead td", "teardown": "td"}]}
    )
    assert err_dead_td and "(missing_teardown)" in err_dead_td

    # 4. Mutual teardown cycle and dropped teardown reference refusals.
    for bad, code in (
        (
            {
                "deliverable": "Mutual teardown cycle",
                "items": [
                    {"id": "a", "worker": "builder", "brief": "A", "teardown": "b"},
                    {"id": "b", "worker": "builder", "brief": "B", "teardown": "a"},
                ],
            },
            "cycle",
        ),
        (
            {
                "deliverable": "Dotted teardown ref",
                "items": [{"id": "a", "worker": "builder", "brief": "A", "teardown": "a.td"}],
            },
            "schema",
        ),
    ):
        with pytest.raises(drive.DriveError) as exc:
            drive.compile_drive(bad)
        assert any(c == code for _, c, _ in exc.value.issues), (bad, exc.value.issues)
    # Dropping a previously dropped target cannot be referenced by teardown in a later revise.
    s5 = setup_lane_story(caps=10, job_caps=10)
    s5(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Drop then reference teardown",
            "items": [
                {"id": "root", "worker": "builder", "brief": "Root"},
                {"id": "gone", "worker": "operator", "brief": "Drop me", "after": ["root"]},
            ],
        },
    )
    s5("drive.revised", "lane-a", revise={"drop": ["gone"]})
    err_drop = refuse_revise(
        s5.state, "lane-a", {"items": [{"id": "x", "worker": "builder", "brief": "X", "teardown": "gone"}]}
    )
    assert err_drop and "(missing_teardown)" in err_drop and "dropped" in err_drop


@pytest.mark.anyio
async def test_obsolete_needs_removed_needs_after_inert_and_legacy_stored_plan_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Obsolete prototype needs keys are removed from drive.schema.json; real runtime keys remain reserved.
    reserved = set(drive.SCHEMA["$defs"]["needs"]["propertyNames"]["not"]["enum"])
    for obsolete in (
        "after",
        "advised",
        "drive",
        "verdict",
        "resources",
        "card",
        "produces",
        "doc",
        "research",
        "isolated",
        "stale_upstreams",
        "kind",
        "kind_revision",
        "overrides",
        "unresolved",
        "round",
        "gate",
        "checks",
        "review",
        "verify",
    ):
        assert obsolete not in reserved
    for active in (
        "always_after",
        "pool_limit",
        "command",
        "host",
        "ref",
        "yield",
        "for",
        "yielded_run",
        "follow",
        "fyi",
        "done",
        "cleanup_for",
        "external_cloud",
        "item",
        "node",
        "order",
        "reworks",
        "max_rework",
        "block_successors",
        "children",
        "criteria",
        "check_id",
        "work",
        "fp",
        "fence_seq",
        "failures",
        "history",
        "spec",
        "teardown",
        "limits",
        "agent_id",
        "steer",
        "dropped",
        "pending",
    ):
        assert active in reserved

    # 2. Ordinary tasks: redundant needs.after is completely inert (no bypass even with after=[] or missing deps).
    story = setup_lane_story(caps=10, job_caps=10)
    story("lane.asked", "lane-a", text="Ordinary task ask")
    ask_id = f"ask-{story.state.seq}"
    story("run.ended", story.state["lane-a"].run, outcome="ok")
    eff = story("task", ask_id, brief="Ordinary with inert needs.after", needs={"after": ["ghost"]})
    t1 = f"task-{story.state.seq}"
    assert story.state[t1].after == () and hosts.deps(story.state[t1]) == ()
    assert any(e.kind == "run.start" and e.data["about"] == t1 for e in eff)
    eff2 = story("task", ask_id, brief="Ordinary with explicit empty after", after=[], needs={"after": ["ghost"]})
    t2 = f"task-{story.state.seq}"
    assert story.state[t2].after == () and hosts.deps(story.state[t2]) == ()
    assert any(e.kind == "run.start" and e.data["about"] == t2 for e in eff2)
    # Explicit bad after is STILL refused on ordinary tasks!
    assert "unknown" in (drive.reduce.RULES["task"](story.state.subjects, ask_id, {"after": ["ghost"]}) or "")

    # 3. Legacy stored plan containing old resources & dotted item id replays cleanly without recompiling!
    db = tmp_path / "legacy_plan.db"
    log, state = Log(db), State()
    state, _ = log.append(state, 1.0, "budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
    state, _ = log.append(state, 2.0, "lane.configured", "lane-a", {"channel": "C1"})
    legacy_plan = {
        "lane_id": "lane-a",
        "ask_id": "ask-3",
        "deliverable": "Legacy persisted plan",
        "items": [
            {
                "id": "exp.v1",
                "work_id": "task-3.exp.v1",
                "task": {
                    "brief": "Legacy exp",
                    "role": "builder",
                    "priority": 0,
                    "repo": None,
                    "effort": None,
                    "group": None,
                    "advances": "",
                    "pick": "",
                    "needs": {
                        "item": "exp.v1",
                        "node": "work",
                        "order": 0,
                        "reworks": 0,
                        "max_rework": 0,
                        "block_successors": True,
                        "resources": ["old-vm"],
                        "teardown": "td",
                    },
                },
            },
            {
                "id": "td",
                "work_id": "task-3.td",
                "deps": ["task-3.exp.v1"],
                "task": {
                    "brief": "Legacy td",
                    "role": "operator",
                    "priority": 0,
                    "repo": None,
                    "effort": None,
                    "group": None,
                    "advances": "",
                    "pick": "",
                    "needs": {
                        "item": "td",
                        "node": "work",
                        "order": 1,
                        "reworks": 0,
                        "max_rework": 0,
                        "block_successors": True,
                        "always_after": ["task-3.exp.v1"],
                    },
                },
            },
        ],
    }
    state, _ = log.append(state, 3.0, "drive.started", "lane-a", {"plan": legacy_plan})
    state, _ = log.append(
        state, 4.0, "run.ended", live_run(state, "task-3.exp.v1"), {"outcome": "failed", "result": "no"}
    )
    assert any(r.about == "task-3.td" for r in state.live(Run))
    log.db.close()

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("legacy stored plan must replay without recompiling")

    with monkeypatch.context() as mp:
        for attr in ("validate_schema", "compile_drive", "plan_start", "plan_revise"):
            mp.setattr(drive, attr, forbidden)
        assert Log(db).replay() == state
        assert Log(db).replay(rebuild=True) == state


def test_compiled_output_started_comparison_noop_gate_rewire_and_exotic_teardown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(changes.REPOS, "acme/app", changes.Repo("acme/app", {}, clone=Path("/acme")))
    # 1. Compiled-output comparison checks every immutable field (direct and via kind) while allowing
    #    no-op restatements, default-equivalent kind edits, kind detachment, and upstream gate rewiring.
    s1 = setup_lane_story(caps=10, job_caps=10)
    defn = {
        "deliverable": "Started compiled-output comparison",
        "kinds": {"k": {"worker": "builder"}},
        "items": [
            {
                "id": "w",
                "kind": "k",
                "brief": "Main worker",
                "repo": "acme/app",
                "effort": "high",
                "group": "g1",
                "advances": "milestone",
                "pick": "opt1",
                "needs": {"eta": 100},
                "teardown": "td",
            },
            {
                "id": "j",
                "worker": "job",
                "brief": "Job item",
                "command": "echo hi",
                "host": "box",
                "repo": "acme/app",
                "ref": "main",
            },
            {"id": "up", "worker": "builder", "brief": "Upstream item"},
            {"id": "done_dep", "worker": "builder", "brief": "Completed downstream", "after": ["up"]},
            {"id": "td", "worker": "operator", "brief": "Cleanup", "after": ["w", "j"]},
        ],
    }
    s1("drive.started", "lane-a", drive=defn)
    seq1 = s1.state.seq
    w_id, j_id, up_id, dep_id = (f"task-{seq1}.{k}" for k in ("w", "j", "up", "done_dep"))
    w_run, j_run = live_run(s1.state, w_id), live_run(s1.state, j_id)

    for patch, field in (
        ({"id": "w", "brief": "Changed"}, "brief"),
        ({"id": "w", "worker": "find"}, "worker"),
        ({"id": "w", "repo": "acme/other"}, "repo"),
        ({"id": "w", "effort": "xhigh"}, "effort"),
        ({"id": "w", "group": "g2"}, "group"),
        ({"id": "w", "advances": "other"}, "advances"),
        ({"id": "w", "pick": "opt2"}, "pick"),
        ({"id": "w", "max_rework": 0}, "max_rework"),
        ({"id": "w", "block_successors": False}, "block_successors"),
        ({"id": "w", "teardown": None}, "teardown"),
        ({"id": "w", "after": ["up"]}, "after"),
        ({"id": "w", "needs": {"eta": 200}}, "needs"),
        ({"id": "w", "needs": None}, "needs"),
        ({"id": "j", "command": "echo bye"}, "command"),
        ({"id": "j", "host": "local"}, "host"),
        ({"id": "j", "ref": "dev"}, "ref"),
    ):
        err = refuse_revise(s1.state, "lane-a", {"items": [patch]})
        assert err and "(started)" in err and field in err, (patch, err)

    # Kind edit matching compiled defaults (max_rework=2, block_successors=True) + no-op restatement succeed!
    eff_ok = s1(
        "drive.revised",
        "lane-a",
        revise={
            "kinds": {"k": {"max_rework": 2, "block_successors": True}},
            "items": [{"id": "w", "brief": "Main worker", "after": [], "priority": 3}],
        },
    )
    assert not any(e.kind == "run.stop" for e in eff_ok)
    assert s1.state[w_run].open and s1.state[j_run].open and s1.state[w_id].priority == 3

    # Detaching started item from kind while keeping identical compiled fields + deleting kind in one revise succeeds.
    s1(
        "drive.revised",
        "lane-a",
        revise={"kinds": {"k": None}, "items": [{"id": "w", "kind": None, "worker": "builder"}]},
    )
    assert "k" not in s1.state[s1.state[w_id].ask].kinds and s1.state[w_run].open

    # Complete up -> done_dep completes ok (started, not running); adding check to up rewires done_dep without refusal!
    s1("run.ended", live_run(s1.state, up_id), outcome="ok", result="up ok")
    s1("run.ended", live_run(s1.state, dep_id), outcome="ok", result="dep ok")
    assert not s1.state[dep_id].open
    s1("drive.revised", "lane-a", revise={"items": [{"id": "up", "checks": [{"id": "c1", "command": "echo c1"}]}]})
    assert s1.state[dep_id].after == (f"{up_id}.check.c1",)

    # 2. Exotic started teardown guard: outer fails -> td starts via always_after while mid stays unstarted;
    #    revising mid to drop outer and target already-started td MUST be refused with (started)!
    s2 = setup_lane_story(caps=10, job_caps=10)
    s2(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Exotic started teardown guard",
            "items": [
                {"id": "outer", "worker": "builder", "brief": "Outer", "teardown": "td"},
                {"id": "mid", "worker": "builder", "brief": "Mid", "after": ["outer"]},
                {"id": "td", "worker": "operator", "brief": "TD", "after": ["mid"]},
            ],
        },
    )
    seq2 = s2.state.seq
    outer2, td2 = f"task-{seq2}.outer", f"task-{seq2}.td"
    s2("run.ended", live_run(s2.state, outer2), outcome="failed", result="outer crashed")
    assert live_run(s2.state, td2)
    err_mid = refuse_revise(s2.state, "lane-a", {"items": [{"id": "mid", "after": [], "teardown": "td"}]})
    assert err_mid and "(started)" in err_mid and "already started" in err_mid


def test_dead_items_nested_failed_cleanup_no_stale_limits_resurrection_and_non_lossless_guards() -> None:
    # 1. Deep nested failed owners (outer failed, inner stopped, td_inner failed) + ordinary dependent + gate_sib:
    #    sibling revise preserves always_after on td_outer without marking gate_sib or letting ord_dep run on failure.
    s1 = setup_lane_story(caps=10, job_caps=10)
    s1(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Deep nested failed cleanup",
            "limits": {"workers": 6},
            "items": [
                {"id": "outer", "worker": "builder", "brief": "Create VPC", "teardown": "td_outer"},
                {"id": "inner", "worker": "builder", "brief": "Create VM", "after": ["outer"], "teardown": "td_inner"},
                {"id": "ord_dep", "worker": "research", "brief": "Ordinary after outer", "after": ["outer"]},
                {
                    "id": "td_inner",
                    "worker": "operator",
                    "brief": "Destroy VM",
                    "checks": [{"id": "gone", "command": "echo gone"}],
                },
                {"id": "gate_sib", "worker": "builder", "brief": "Holds td_outer"},
                {"id": "td_outer", "worker": "operator", "brief": "Destroy VPC", "after": ["td_inner", "gate_sib"]},
                {"id": "sib", "worker": "builder", "brief": "Sibling"},
            ],
        },
    )
    seq1 = s1.state.seq
    outer, inner, ord_dep = (f"task-{seq1}.{k}" for k in ("outer", "inner", "ord_dep"))
    td_in, td_in_c, gate_sib, td_out = (
        f"task-{seq1}.{k}" for k in ("td_inner", "td_inner.check.gone", "gate_sib", "td_outer")
    )
    s1("run.ended", live_run(s1.state, outer), outcome="failed", result="vpc failed")
    s1("task.stopped", inner, why="never needed")
    s1("run.ended", live_run(s1.state, td_in), outcome="failed", result="vm cleanup failed")
    assert (
        s1.state[outer].outcome == "failed"
        and s1.state[inner].outcome == "stopped"
        and s1.state[td_in].outcome == "failed"
    )
    assert not any(r.about in (ord_dep, td_out) for r in s1.state.of(Run))

    # Clear limits while dead outer (order 0) still stores old limits, then revise sib without limits:
    # dead item's stale limits MUST NOT resurrect!
    s1("drive.revised", "lane-a", revise={"limits": None})
    s1("drive.revised", "lane-a", revise={"items": [{"id": "sib", "priority": 7}]})
    assert "limits" not in s1.state[td_out].needs and "pool_limit" not in s1.state[td_out].needs
    assert set(s1.state[td_out].needs["always_after"]) == {outer, td_in_c}
    assert gate_sib not in s1.state[td_out].needs["always_after"]
    assert "always_after" not in s1.state[ord_dep].needs

    # Completing gate_sib launches td_outer while ordinary ord_dep stays blocked on failed outer.
    eff = s1("run.ended", live_run(s1.state, gate_sib), outcome="ok", result="go")
    assert any(e.kind == "run.start" and e.data["about"] == td_out for e in eff)
    assert not any(r.about == ord_dep for r in s1.state.of(Run))
    assert dangling(s1.state) == [] and stalled(s1.state) == []

    # 2. Non-lossless guards for dead items:
    #    - kind used only by dead item can be deleted or edited incompatibly
    #    - dead local job does not block remote (local=False) revise
    #    - stopped dead item depending on dropped unstarted item / withdrawn external decision does not brick revise
    s2 = setup_lane_story(caps=10, job_caps=10)
    s2("lane.asked", "lane-a", text="Dead guards")
    ask2 = f"ask-{s2.state.seq}"
    s2("run.ended", s2.state["lane-a"].run, outcome="ok")
    s2("decide", ask2, doc=ASKED)
    dec2 = f"dec-{s2.state.seq}"
    s2("decision.answered", dec2, answer="Merge")
    s2(
        "drive.started",
        ask2,
        drive={
            "deliverable": "Dead item non-lossless guards",
            "kinds": {"deadk": {"worker": "builder"}},
            "items": [
                {"id": "d_kind", "kind": "deadk", "brief": "Dead kind user", "effort": "high", "after": [dec2]},
                {"id": "d_loc", "worker": "job", "brief": "Dead local job", "command": "echo loc", "host": "local"},
                {"id": "hold", "worker": "builder", "brief": "Blocker"},
                {"id": "drop_me", "worker": "builder", "brief": "To drop", "after": ["hold"]},
                {"id": "d_stop", "worker": "builder", "brief": "Stopped dep", "after": ["drop_me"]},
                {"id": "live_a", "kind": "deadk", "brief": "Live A", "after": ["hold"]},
            ],
        },
    )
    seq2 = s2.state.seq
    s2("run.ended", live_run(s2.state, f"task-{seq2}.d_kind"), outcome="failed", result="boom")
    s2("run.ended", live_run(s2.state, f"task-{seq2}.d_loc"), outcome="failed", result="loc boom")
    s2("task.stopped", f"task-{seq2}.d_stop", why="skip")
    s2("decision.closed", dec2, why="withdrawn")

    # Drop drop_me (only referenced by stopped d_stop), edit deadk incompatibly to job, then detach & delete deadk.
    s2(
        "drive.revised",
        ask2,
        revise={"drop": ["drop_me"], "kinds": {"deadk": {"worker": "job", "command": "echo job"}}},
    )
    assert s2.state[f"task-{seq2}.live_a"].role == hosts.JOB
    s2(
        "drive.revised",
        ask2,
        revise={"kinds": {"deadk": None}, "items": [{"id": "live_a", "kind": None, "worker": "builder"}]},
    )
    assert "deadk" not in s2.state[ask2].kinds
    # Remote revise (local=False) succeeds despite dead local job d_loc!
    rem_plan = drive.plan_revise(
        s2.state.subjects,
        ask2,
        {"items": [{"id": "rem_box", "worker": "job", "brief": "Remote box", "command": "echo ok"}]},
        local=False,
    )
    assert [sp["id"] for sp in rem_plan["items"]] == ["rem_box"]

    # 3. Dropping the ONLY existing item while adding a new item referencing it is refused in same revise;
    #    superseded check of live item still reports 'use item id' (not 'was dropped').
    s3 = setup_lane_story(caps=10, job_caps=10)
    s3(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Single item drop ref",
            "items": [
                {
                    "id": "only",
                    "worker": "builder",
                    "brief": "Only item",
                    "checks": [{"id": "c1", "command": "echo 1"}],
                }
            ],
        },
    )
    seq3 = s3.state.seq
    only_c1 = f"task-{seq3}.only.check.c1"
    # Replace check c1 -> [] so only_c1 is superseded while only stays live, then verify non-dropped own-task message.
    s3("drive.revised", "lane-a", revise={"items": [{"id": "only", "checks": []}]})
    err_own = refuse_revise(
        s3.state, "lane-a", {"items": [{"id": "n1", "worker": "builder", "brief": "N1", "after": [only_c1]}]}
    )
    assert err_own and "use item id" in err_own
    # Fresh drive with one unstarted item (held by decision) dropped while new item references it in same revise.
    s4 = setup_lane_story(caps=10, job_caps=10)
    s4("lane.asked", "lane-a", text="Solo drop")
    ask4 = f"ask-{s4.state.seq}"
    s4("run.ended", s4.state["lane-a"].run, outcome="ok")
    s4("decide", ask4, doc=ASKED)
    dec4 = f"dec-{s4.state.seq}"
    s4(
        "drive.started",
        ask4,
        drive={
            "deliverable": "Solo unstarted drop",
            "items": [
                {
                    "id": "solo",
                    "worker": "builder",
                    "brief": "Solo",
                    "after": [dec4],
                    "checks": [{"id": "c1", "command": "echo 1"}],
                }
            ],
        },
    )
    seq4 = s4.state.seq
    for ref in ("solo", f"task-{seq4}.solo", f"task-{seq4}.solo.check.c1"):
        err_solo = refuse_revise(
            s4.state,
            ask4,
            {"drop": ["solo"], "items": [{"id": "rep", "worker": "builder", "brief": "Rep", "after": [ref]}]},
        )
        assert err_solo and "was dropped" in err_solo and "(unknown_endpoint)" in err_solo, (ref, err_solo)
    err_solo_td = refuse_revise(
        s4.state,
        ask4,
        {"drop": ["solo"], "items": [{"id": "rep", "worker": "builder", "brief": "Rep", "teardown": "solo"}]},
    )
    assert err_solo_td and "was dropped" in err_solo_td and "(missing_teardown)" in err_solo_td
    assert dangling(s1.state) == [] and stalled(s1.state) == []
    assert dangling(s2.state) == [] and stalled(s2.state) == []
    assert dangling(s3.state) == [] and stalled(s3.state) == []
    assert dangling(s4.state) == [] and stalled(s4.state) == []


@pytest.mark.anyio
async def test_dead_verdict_drive_needs_and_duplicate_preflight_removed(tmp_path: Path) -> None:
    from cc_unichat import daemon as daemon_mod

    assert not hasattr(daemon_mod, "drive_plan")
    assert not hasattr(drive, "FORBIDDEN_REV")

    # 1. needs.drive is inert: cannot spoof drive_key or split a drive's pool_limit on drive or ordinary tasks.
    s1 = setup_lane_story(caps=10, job_caps=10)
    d_spoof = {
        "deliverable": "Pool limit resists needs.drive",
        "limits": {"workers": 1},
        "items": [
            {"id": "a", "worker": "builder", "brief": "A", "needs": {"drive": "pool-a"}},
            {"id": "b", "worker": "builder", "brief": "B", "needs": {"drive": "pool-b"}},
        ],
    }
    s1("drive.started", "lane-a", drive=d_spoof)
    seq1 = s1.state.seq
    ta, tb = f"task-{seq1}.a", f"task-{seq1}.b"
    assert hosts.drive_key(s1.state[ta]) == seq1 and hosts.drive_key(s1.state[tb]) == seq1
    assert len([r for r in s1.state.live(Run) if r.about in (ta, tb) and r.held is None]) == 1
    ord_t = Task(id="task-999", wait=OWNER, ask="ask-1", lane="lane-a", brief="Plain", needs={"drive": "fake"})
    assert hosts.drive_key(ord_t) is None

    # 2. data.verdict is completely ignored (only result body passes review); needs.verdict is never written;
    #    a saved task carrying legacy needs["verdict"] still loads cleanly and never leaks past fence_seq.
    s2 = setup_lane_story(caps=10, job_caps=10)
    d_rev = {
        "deliverable": "Result-only verdict and no needs.verdict",
        "items": [
            {"id": "w", "worker": "builder", "brief": "Work", "criteria": [{"text": "Measured p99"}], "max_rework": 1}
        ],
    }
    s2("drive.started", "lane-a", drive=d_rev)
    seq2 = s2.state.seq
    w2, r2 = f"task-{seq2}.w", f"task-{seq2}.w.review"
    s2("run.ended", live_run(s2.state, w2), outcome="ok", result="v0")
    forged_data = {"verdict": "pass", "reasons": ["forged data verdict"]}
    s2("run.ended", live_run(s2.state, r2), outcome="ok", result="plain lgtm", verdict=forged_data)
    assert s2.state[w2].open and s2.state[w2].needs["reworks"] == 1 and "verdict" not in s2.state[r2].needs
    s2("run.ended", live_run(s2.state, w2), outcome="ok", result="v1")
    s2("run.ended", live_run(s2.state, r2), outcome="ok", result=_verdict(True, "c1", "measured p99=8ms ok"))
    assert s2.state[r2].outcome == "ok" and "verdict" not in s2.state[r2].needs
    assert "measured p99=8ms ok" in (hosts.gate_result(s2.state, s2.state[r2]) or "")
    legacy_rev = replace(s2.state[r2], needs={**s2.state[r2].needs, "verdict": "stale saved verdict"})
    s2_legacy = s2.state.put(legacy_rev)
    assert "measured p99=8ms ok" in (hosts.gate_result(s2_legacy, s2_legacy[r2]) or "")
    fenced_state, _ = drive.reduce.fence_task(s2_legacy, Event(999, 999.0, "drive.revised", "lane-a", {}), legacy_rev)
    assert hosts.gate_result(fenced_state, fenced_state[r2]) is None

    # 3. Unified daemon.prepare backs refusal() and answer() identically (remote-run, cross-lane, non-owner, check).
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    d = Daemon(Log(tmp_path / "unified.db"), execs, now=lambda: 100.0)
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        d.submit("lane.configured", "lane-b", {"channel": "C2"})
        d.submit("lane.asked", "lane-a", {"text": "Host remote run"})
        ask_a = f"ask-{d.state.seq}"
        d.submit("run.ended", d.state["lane-a"].run, {"outcome": "ok"})
        d.submit("task", ask_a, {"brief": "Remote worker", "role": "builder"})
        rem_run = live_run(d.state, f"task-{d.state.seq}")
        defn = {"deliverable": "Unified preflight", "items": [{"id": "a", "worker": "builder", "brief": "A"}]}
        for req, local, needle in (
            ({"kind": "drive.started", "subject": "lane-a", "data": {"run": rem_run, "drive": defn}}, True, "tailnet"),
            ({"kind": "drive.started", "subject": "lane-b", "data": {"run": rem_run, "drive": defn}}, False, "outside"),
            (
                {"kind": "drive.started", "subject": "lane-a", "data": {"run": rem_run, "drive": defn}},
                False,
                "coordinator",
            ),
            ({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}}, False, "outside"),
        ):
            why = refusal(d.state, req, local=local)
            ans = d.answer(req, local=local)
            assert why is not None and needle in why and ans == {"refused": why}
        assert refusal(d.state, {"kind": "drive.check", "subject": "lane-a", "data": {"drive": defn}}) == "drive.check"
        chk = d.answer({"kind": "drive.check", "subject": "lane-a", "data": {"drive": defn}}, local=True)
        assert chk["ok"] is True and d.state.defects == {}
    finally:
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


@pytest.mark.anyio
async def test_drive_revise_preserves_dynamic_yield_waits_and_compares_declared_deps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "yield_revise.db"
    d = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Yield-safe drive revisions",
            "items": [
                {"id": "a", "worker": "research", "brief": "Research A"},
                {"id": "b", "worker": "research", "brief": "Research B", "after": ["a"]},
                {"id": "c", "worker": "builder", "brief": "Independent C"},
                {"id": "u", "worker": "builder", "brief": "Unstarted U", "after": ["c"]},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in st
        ask_id = st["ask"]
        ta, tb, tc, tu = (st["tasks"][k] for k in ("a", "b", "c", "u"))
        ra = live_run(d.state, ta)

        # 1. Started worker `a` yields to a job while running -> adds job to ta.after and sets yielded_run.
        d.submit(
            "task",
            ask_id,
            {
                "brief": "bench A",
                "role": hosts.JOB,
                "run": ra,
                "needs": {"command": "bench", "host": hosts.BOX, "yield": True},
            },
        )
        ja = f"task-{d.state.seq}"
        rja = live_run(d.state, ja)
        assert ja in d.state[ta].after and d.state[ta].needs["yielded_run"] == ra

        # Unrelated revise (editing c and adding d_new) MUST succeed while yield job is in ta.after!
        r1 = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {"id": "c", "priority": 5},
                            {"id": "d_new", "worker": "rote", "brief": "Added D", "after": ["c"]},
                        ]
                    }
                },
            }
        )
        assert "seq" in r1, r1
        assert d.state[tc].priority == 5 and ja in d.state[ta].after and d.state[ta].needs["yielded_run"] == ra

        # Yielding run ends -> ta stays open waiting on ja; editing ta's mutable priority/criteria succeeds
        # without dropping ja from ta.after or waking ta early!
        d.submit("run.ended", ra, {"outcome": "ok", "result": "yielding to bench"})
        assert d.state[ta].open and d.state[ta].wait == until(ja)
        r2 = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "a", "priority": 9, "criteria": [{"text": "Cite bench"}]}]}},
            }
        )
        assert "seq" in r2, r2
        assert d.state[ta].priority == 9 and d.state[ta].after == (ja,) and d.state[ta].wait == until(ja)
        assert not any(r.about == ta for r in d.state.live(Run))

        # Started yielded item STILL refuses editing declared `after` (both other items and naming the yield job).
        for bad_after in (["c"], [ja]):
            bad = d.answer(
                {
                    "kind": "drive.revised",
                    "subject": ask_id,
                    "data": {"revise": {"items": [{"id": "a", "after": bad_after}]}},
                }
            )
            assert "refused" in bad and "cannot edit after" in bad["refused"]

        # 2. Unstarted item `u` with a dynamic `for` job preserves it across unrelated and self revisions!
        d.submit(
            "task",
            ask_id,
            {"brief": "prep U", "role": hosts.JOB, "needs": {"command": "prep", "host": hosts.BOX, "for": tu}},
        )
        ju = f"task-{d.state.seq}"
        assert d.state[tu].after == (tc, ju)
        r3 = d.answer({"kind": "drive.revised", "subject": ask_id, "data": {"revise": {"limits": {"jobs": 5}}}})
        assert "seq" in r3, r3
        assert d.state[tu].after == (tc, ju)
        r4 = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "u", "brief": "Updated U", "after": ["d_new"]}]}},
            }
        )
        assert "seq" in r4, r4
        td_new = r1["tasks"]["d_new"]
        assert d.state[tu].brief == "Updated U" and d.state[tu].after == (td_new, ju)

        # 3. Dynamic yield cycle check: yield job depending on unstarted item `e` blocks revising `e` after `a`.
        r5 = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "e", "worker": "rote", "brief": "After C", "after": ["c"]}]}},
            }
        )
        assert "seq" in r5, r5
        te = r5["tasks"]["e"]
        d.submit(
            "task",
            ask_id,
            {
                "brief": "cycle probe",
                "role": hosts.JOB,
                "after": [te],
                "needs": {"command": "probe", "host": hosts.BOX, "for": ta},
            },
        )
        j_cyc = f"task-{d.state.seq}"
        cyc = d.answer(
            {"kind": "drive.revised", "subject": ask_id, "data": {"revise": {"items": [{"id": "e", "after": ["a"]}]}}}
        )
        assert "refused" in cyc and "(cycle)" in cyc["refused"]

        # 4. Yield jobs complete -> `a` resumes with durable job evidence, and post-completion revise still works!
        d.submit("run.ended", rja, {"outcome": "ok", "result": "p99=7ms"})
        d.submit("run.ended", live_run(d.state, tc), {"outcome": "ok", "result": "c ok"})
        d.submit("run.ended", live_run(d.state, te), {"outcome": "ok", "result": "e ok"})
        d.submit("run.ended", live_run(d.state, j_cyc), {"outcome": "ok", "result": "probe ok"})
        ra2 = live_run(d.state, ta)
        assert ra2 != ra
        ev_ids = [row["id"] for row in hosts.dep_evidence(d.state, d.state[ta])]
        assert ja in ev_ids and j_cyc in ev_ids
        d.submit("run.ended", ra2, {"outcome": "ok", "result": "A done"})
        d.submit(
            "run.ended", live_run(d.state, f"{ta}.review"), {"outcome": "ok", "result": _verdict(True, "c1", "cited")}
        )
        r6 = d.answer(
            {"kind": "drive.revised", "subject": ask_id, "data": {"revise": {"items": [{"id": "b", "priority": 3}]}}}
        )
        assert "seq" in r6, r6
        assert d.state[tb].priority == 3 and d.state.defects == {}
        assert dangling(d.state) == [] and stalled(d.state) == []

        # Replay and rebuild without compiler must match identically.
        def forbidden(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("replay must not recompile stored drive plans")

        with monkeypatch.context() as mp:
            mp.setattr(drive, "compile_drive", forbidden)
            mp.setattr(drive, "plan_revise", forbidden)
            assert Log(db).replay() == d.state
            assert Log(db).replay(rebuild=True) == d.state
    finally:
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


@pytest.mark.anyio
async def test_pending_check_and_review_removal_honored_on_final_failure_and_unblocks_successors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    db = tmp_path / "pending_fail.db"
    d = Daemon(Log(db), execs, now=lambda: 200.0)
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 20, "job_caps": 20})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Honor accepted pending edits before obsolete gates reject",
            "items": [
                {
                    "id": "rm_chk",
                    "worker": "builder",
                    "brief": "Remove check at max_rework=0",
                    "checks": [{"id": "c1", "command": "false"}],
                    "max_rework": 0,
                    "teardown": "td_chk",
                },
                {"id": "succ_chk", "worker": "rote", "brief": "After rm_chk", "after": ["rm_chk"]},
                {"id": "td_chk", "worker": "operator", "brief": "Teardown rm_chk", "after": ["rm_chk"]},
                {
                    "id": "rm_rev",
                    "worker": "builder",
                    "brief": "Remove review at max_rework=0",
                    "criteria": [{"text": "Check passes", "check": "c1"}, {"text": "Review passes"}],
                    "checks": [{"id": "c1", "command": "true"}],
                    "verify": True,
                    "max_rework": 0,
                },
                {"id": "succ_rev", "worker": "rote", "brief": "After rm_rev", "after": ["rm_rev"]},
                {
                    "id": "rm_rev_only",
                    "worker": "builder",
                    "brief": "Remove standalone review on crash at max_rework=0",
                    "verify": True,
                    "max_rework": 0,
                },
                {"id": "succ_rev_only", "worker": "rote", "brief": "After rm_rev_only", "after": ["rm_rev_only"]},
                {
                    "id": "rep_chk",
                    "worker": "builder",
                    "brief": "Replace check c1->c2 at max_rework=0",
                    "checks": [{"id": "c1", "command": "false"}],
                    "max_rework": 0,
                },
                {"id": "succ_rep", "worker": "rote", "brief": "After rep_chk", "after": ["rep_chk"]},
                {
                    "id": "mod_chk",
                    "worker": "builder",
                    "brief": "Modify check command at max_rework=0",
                    "checks": [{"id": "c1", "command": "echo bad"}],
                    "max_rework": 0,
                },
                {"id": "succ_mod", "worker": "rote", "brief": "After mod_chk", "after": ["mod_chk"]},
                {
                    "id": "keep_chk",
                    "worker": "builder",
                    "brief": "Unchanged c2 still rejects even when earlier c1 is removed in pending",
                    "checks": [{"id": "c1", "command": "true"}, {"id": "c2", "command": "false"}],
                    "max_rework": 0,
                },
                {"id": "succ_keep", "worker": "rote", "brief": "After keep_chk", "after": ["keep_chk"]},
                {
                    "id": "exhaust_chk",
                    "worker": "builder",
                    "brief": "Remove check on final rework round (max_rework=1)",
                    "checks": [{"id": "c1", "command": "false"}],
                    "max_rework": 1,
                },
                {"id": "succ_exh", "worker": "rote", "brief": "After exhaust_chk", "after": ["exhaust_chk"]},
                {
                    "id": "mid_rm",
                    "worker": "builder",
                    "brief": "Remove check with remaining rework does not burn rework",
                    "checks": [{"id": "c1", "command": "false"}],
                    "max_rework": 2,
                },
                {"id": "succ_mid", "worker": "rote", "brief": "After mid_rm", "after": ["mid_rm"]},
            ],
        }
        st = d.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        assert "seq" in st, st
        ask_id = st["ask"]
        t = st["tasks"]

        # Finish round-0 work on every item so checks/reviews are running.
        for name in ("rm_chk", "rm_rev", "rm_rev_only", "rep_chk", "mod_chk", "keep_chk", "exhaust_chk", "mid_rm"):
            d.submit("run.ended", live_run(d.state, t[name]), {"outcome": "ok", "result": f"{name} v0"})
        # Advance rm_rev past c1 into running review, and keep_chk past c1 into running c2.
        d.submit("run.ended", live_run(d.state, f"{t['rm_rev']}.check.c1"), {"outcome": "ok", "result": "c1 ok"})
        d.submit("run.ended", live_run(d.state, f"{t['keep_chk']}.check.c1"), {"outcome": "ok", "result": "c1 ok"})
        # Exhaust exhaust_chk's 1 allowed rework so round 1 is its final round (reworks == max_rework == 1).
        d.submit("run.ended", live_run(d.state, f"{t['exhaust_chk']}.check.c1"), {"outcome": "failed", "result": "r0"})
        d.submit("run.ended", live_run(d.state, t["exhaust_chk"]), {"outcome": "ok", "result": "exh v1"})
        assert d.state[t["exhaust_chk"]].needs["reworks"] == 1

        runs = {
            "rm_chk": live_run(d.state, f"{t['rm_chk']}.check.c1"),
            "rm_rev": live_run(d.state, f"{t['rm_rev']}.review"),
            "rm_rev_only": live_run(d.state, f"{t['rm_rev_only']}.review"),
            "rep_chk": live_run(d.state, f"{t['rep_chk']}.check.c1"),
            "mod_chk": live_run(d.state, f"{t['mod_chk']}.check.c1"),
            "keep_chk": live_run(d.state, f"{t['keep_chk']}.check.c2"),
            "exhaust_chk": live_run(d.state, f"{t['exhaust_chk']}.check.c1"),
            "mid_rm": live_run(d.state, f"{t['mid_rm']}.check.c1"),
        }

        # Apply accepted deferred revisions while checks/reviews are running!
        rv = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {"id": "rm_chk", "checks": []},
                            {"id": "rm_rev", "criteria": [{"text": "Check passes", "check": "c1"}], "verify": None},
                            {"id": "rm_rev_only", "verify": None},
                            {"id": "rep_chk", "checks": [{"id": "c2", "command": "true"}]},
                            {"id": "mod_chk", "checks": [{"id": "c1", "command": "echo fixed"}]},
                            {"id": "keep_chk", "checks": [{"id": "c2", "command": "false"}]},
                            {"id": "exhaust_chk", "checks": []},
                            {"id": "mid_rm", "checks": []},
                        ]
                    }
                },
            }
        )
        assert "seq" in rv, rv
        for name in runs:
            assert "pending" in d.state[t[name]].needs and d.state[runs[name]].open

        # 1. rm_chk: removed check fails at max_rework=0 -> superseded, succ_chk & td_chk rewired to work and start!
        d.submit("run.ended", runs["rm_chk"], {"outcome": "failed", "result": "obsolete check failed"})
        assert d.state[f"{t['rm_chk']}.check.c1"].outcome == "superseded"
        assert "pending" not in d.state[t["rm_chk"]].needs and "failures" not in d.state[t["rm_chk"]].needs
        assert d.state[t["succ_chk"]].after == (t["rm_chk"],)
        assert d.state[t["td_chk"]].after == (t["rm_chk"],)
        assert d.state[t["td_chk"]].needs["always_after"] == [t["rm_chk"]]
        assert any(r.about == t["succ_chk"] for r in d.state.live(Run))
        assert any(r.about == t["td_chk"] for r in d.state.live(Run))

        # 2. rm_rev: removed review returns fail verdict at max_rework=0 -> superseded, c1 stays ok, succ_rev starts!
        d.submit("run.ended", runs["rm_rev"], {"outcome": "ok", "result": _verdict(False, "c2", "obsolete review")})
        assert d.state[f"{t['rm_rev']}.review"].outcome == "superseded"
        assert d.state[f"{t['rm_rev']}.check.c1"].outcome == "ok"
        assert d.state[t["succ_rev"]].after == (f"{t['rm_rev']}.check.c1",)
        assert any(r.about == t["succ_rev"] for r in d.state.live(Run))

        # 3. rm_rev_only: removed standalone review crashes -> superseded, succ_rev_only rewired to work and starts!
        d.submit("run.ended", runs["rm_rev_only"], {"outcome": "failed", "result": "reviewer crash"})
        assert d.state[f"{t['rm_rev_only']}.review"].outcome == "superseded"
        assert d.state[t["succ_rev_only"]].after == (t["rm_rev_only"],)
        assert any(r.about == t["succ_rev_only"] for r in d.state.live(Run))

        # 4. rep_chk: replaced check c1 fails at max_rework=0 -> c1 superseded, c2 runs, succ_rep waits for c2!
        d.submit("run.ended", runs["rep_chk"], {"outcome": "failed", "result": "c1 bad"})
        assert d.state[f"{t['rep_chk']}.check.c1"].outcome == "superseded"
        assert d.state[f"{t['rep_chk']}.check.c2"].open
        assert d.state[t["succ_rep"]].after == (f"{t['rep_chk']}.check.c2",)
        assert not any(r.about == t["succ_rep"] for r in d.state.of(Run))
        d.submit("run.ended", live_run(d.state, f"{t['rep_chk']}.check.c2"), {"outcome": "ok", "result": "c2 ok"})
        assert any(r.about == t["succ_rep"] for r in d.state.live(Run))

        # 5. mod_chk: modified check fails at max_rework=0 -> runs revised command; if revised also fails, rejects!
        d.submit("run.ended", runs["mod_chk"], {"outcome": "failed", "result": "old cmd failed"})
        assert d.state[f"{t['mod_chk']}.check.c1"].open
        assert d.state[f"{t['mod_chk']}.check.c1"].needs["command"] == "echo fixed"
        mod_r2 = live_run(d.state, f"{t['mod_chk']}.check.c1")
        assert mod_r2 != runs["mod_chk"] and not any(r.about == t["succ_mod"] for r in d.state.of(Run))
        d.submit("run.ended", mod_r2, {"outcome": "failed", "result": "revised cmd failed"})
        assert d.state[f"{t['mod_chk']}.check.c1"].outcome == "rejected"
        assert not any(r.about == t["succ_mod"] for r in d.state.of(Run))

        # 6. keep_chk: UNCHANGED c2 fails at max_rework=0 despite pending removal of earlier c1 -> STILL rejects!
        d.submit("run.ended", runs["keep_chk"], {"outcome": "failed", "result": "real c2 failure"})
        assert d.state[f"{t['keep_chk']}.check.c2"].outcome == "rejected"
        assert "pending" not in d.state[t["keep_chk"]].needs
        assert not any(r.about == t["succ_keep"] for r in d.state.of(Run))

        # 7. exhaust_chk: final rework failure with pending removal honors edit and starts succ_exh!
        d.submit("run.ended", runs["exhaust_chk"], {"outcome": "failed", "result": "final obsolete fail"})
        assert d.state[f"{t['exhaust_chk']}.check.c1"].outcome == "superseded"
        assert d.state[t["succ_exh"]].after == (t["exhaust_chk"],)
        assert any(r.about == t["succ_exh"] for r in d.state.live(Run))

        # 8. mid_rm: removed check with remaining rework supersedes cleanly without burning a rework!
        d.submit("run.ended", runs["mid_rm"], {"outcome": "failed", "result": "obsolete mid fail"})
        assert d.state[f"{t['mid_rm']}.check.c1"].outcome == "superseded"
        assert d.state[t["mid_rm"]].needs["reworks"] == 0 and not d.state[t["mid_rm"]].open
        assert d.state[t["succ_mid"]].after == (t["mid_rm"],)
        assert any(r.about == t["succ_mid"] for r in d.state.live(Run))

        assert d.state.defects == {}
        assert dangling(d.state) == [] and stalled(d.state) == []

        def forbidden(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("replay must not recompile stored drive plans")

        with monkeypatch.context() as mp:
            mp.setattr(drive, "compile_drive", forbidden)
            mp.setattr(drive, "plan_revise", forbidden)
            assert Log(db).replay() == d.state
            assert Log(db).replay(rebuild=True) == d.state
    finally:
        for t in list(d.running):
            t.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


def test_drive_worker_prompt_and_owner_role_describe_check_handoff() -> None:
    from cc_unichat import config

    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Produce report",
            "items": [
                {
                    "id": "w",
                    "worker": "builder",
                    "brief": "Write the report",
                    "criteria": [{"text": "Passes check", "check": "c1"}, {"text": "Looks right"}],
                    "checks": [{"id": "c1", "command": "true"}],
                }
            ],
        },
    )
    s = story.state.seq
    wid, cid, rid = f"task-{s}.w", f"task-{s}.w.check.c1", f"task-{s}.w.review"
    note = run.projection(story.state, wid)["result"]
    assert "final message" in note and "deliverable" in note and "never a pointer to a file" in note
    for other in (cid, rid, "lane-a"):
        assert "result" not in run.projection(story.state, other)
    owner = config.text("roles/owner.md")
    assert "$CCU_RESULT" in owner and "worker's checkout ended on" in owner and "not the worker's reply" not in owner


@pytest.mark.anyio
async def test_check_result_handoff_ccu_result_and_worker_exit_commit_on_local_and_box(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil
    import subprocess
    import sys

    real_git = shutil.which("git")
    assert real_git is not None
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setattr(run.effects, "URL", "")
    monkeypatch.setattr(run, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    for k, v in (
        ("GIT_AUTHOR_NAME", "t"),
        ("GIT_AUTHOR_EMAIL", "t@t"),
        ("GIT_COMMITTER_NAME", "t"),
        ("GIT_COMMITTER_EMAIL", "t@t"),
    ):
        monkeypatch.setenv(k, v)

    def git(*argv: str) -> str:
        r = subprocess.run(
            [real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv],
            check=True,
            capture_output=True,
            text=True,
        )
        return r.stdout.strip()

    bare, pusher, clone = tmp_path / "demo.git", tmp_path / "pusher", tmp_path / "clone"
    git("init", "-q", "--bare", "-b", "main", str(bare))
    git("clone", "-q", str(bare), str(pusher))
    (pusher / "marker.txt").write_text("demo-main\n")
    git("-C", str(pusher), "add", "marker.txt")
    git("-C", str(pusher), "commit", "-q", "-m", "initial")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main1 = git("-C", str(pusher), "rev-parse", "HEAD")
    git("clone", "-q", str(bare), str(clone))
    monkeypatch.setitem(run.REPOS, "o/demo", changes.Repo("o/demo", {}, clone))

    async def wait_exit(stream: Path, r: Run) -> tuple[str, dict[str, Any]]:
        for _ in range(400):
            info = run.inspect_stream(stream)
            if info[3] is not None:
                done = run.ended_from(r, info, stream)
                assert done is not None
                return done[0], done[2]
            await asyncio.sleep(0.02)
        raise AssertionError(f"run {r.id} did not exit in time")

    async def run_job(eid: str, state: State, run_id: str, task_id: str) -> tuple[str, dict[str, Any]]:
        eff = Effect("run.start", {"run": run_id, "role": hosts.JOB, "about": task_id, "lane": "lane-a"})
        kind, _, data = await run.start(eid, eff, state)
        return (kind, data) if kind == "run.ended" else await wait_exit(Path(data["stream"]), state[run_id])

    async def run_worker(eid: str, shell_cmd: str, *, record: bool = True) -> dict[str, Any]:
        tree = await run.checkout(eid, clone, "o/demo")
        stream, gate = home / f"{eid}.jsonl", home / f"{eid}.pid"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        py = (
            "import json, subprocess, sys; "
            "p = subprocess.run(['sh', '-c', sys.argv[1]], check=True); "
            "print(json.dumps({'type':'result','subtype':'success','is_error':False,'result':'ok'}), flush=True)"
        )
        run.detach(
            [sys.executable, "-c", py, shell_cmd],
            stream,
            b"",
            gate,
            trees=[tree],
            record=f"refs/heads/ccu/{eid}" if record else None,
        )
        dummy = Run(id=f"run-{eid}", wait=OWNER, role="builder", about="task-1", lane="lane-a", host="local")
        kind, data = await wait_exit(stream, dummy)
        assert kind == "run.ended" and data["outcome"] == "ok"
        assert not (home / "checkouts" / eid).exists()
        assert len(git("-C", str(clone), "worktree", "list").splitlines()) == 1
        return data

    d_unpushed = await run_worker(
        "w-unpushed",
        "echo worker-local-commit > marker.txt && git add marker.txt && git commit -q -m local-only",
    )
    worker_sha = d_unpushed["head"]
    assert worker_sha and worker_sha != main1
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/w-unpushed") == worker_sha

    d_nocommit = await run_worker("w-nocommit", "true")
    assert d_nocommit["head"] == main1
    assert subprocess.run([real_git, "-C", str(bare), "rev-parse", "refs/heads/ccu/w-nocommit"]).returncode != 0

    d_pushed = await run_worker(
        "w-pushed",
        "echo worker-pushed > marker.txt && git add marker.txt && git commit -q -m pushed"
        " && git push -q origin HEAD:refs/heads/already-pushed",
    )
    assert d_pushed["head"] == git("-C", str(bare), "rev-parse", "refs/heads/already-pushed")
    assert subprocess.run([real_git, "-C", str(bare), "rev-parse", "refs/heads/ccu/w-pushed"]).returncode != 0

    (pusher / "marker.txt").write_text("main-moved\n")
    git("-C", str(pusher), "commit", "-q", "-am", "advance main")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main2 = git("-C", str(pusher), "rev-parse", "HEAD")

    capture = tmp_path / "cap"
    capture.mkdir()
    pwn = tmp_path / "pwned"
    reply = f"Report with $(touch {pwn}) `id` 'q' \"dq\"\nLine 2"

    def probe(tag: str, *, check_no_url: bool = False) -> str:
        guard = 'assert "CCU_URL" not in os.environ; ' if check_no_url else ""
        return (
            "python3 -c 'import os, pathlib, stat, subprocess; "
            f"{guard}"
            'p = pathlib.Path(os.environ["CCU_RESULT"]); '
            f"d = pathlib.Path({json.dumps(str(capture))}); "
            f'(d / "{tag}.res").write_text(p.read_text()); '
            f'(d / "{tag}.path").write_text(str(p)); '
            f'(d / "{tag}.mode").write_text(oct(stat.S_IMODE(p.stat().st_mode))); '
            f'(d / "{tag}.cwd").write_text(os.getcwd()); '
            'hd = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(); '
            f'(d / "{tag}.head").write_text(hd); '
            f'(d / "{tag}.marker").write_text(pathlib.Path("marker.txt").read_text().strip())\''
        )

    step_args_log = capture / "step.args"
    fake_remote = tmp_path / "fake-cc-remote"
    fake_remote.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys, tempfile\n"
        "args = sys.argv[1:]\n"
        "if args[:2] == ['pool', 'claim']:\n"
        "    print(json.dumps({'machine': 'bx-1', 'workspace': 'ws-1'}))\n"
        "elif args[:2] == ['keys', 'push'] or args[:1] == ['destroy']:\n"
        "    pass\n"
        "elif args[:1] == ['step']:\n"
        f"    open({json.dumps(str(step_args_log))}, 'a').write(json.dumps(args) + '\\n')\n"
        "    cmd = args[args.index('--') + 1 :]\n"
        "    with tempfile.TemporaryDirectory() as box_home:\n"
        "        env = {k: v for k, v in os.environ.items() if not k.startswith('CCU_')}\n"
        "        env['HOME'] = box_home\n"
        "        env['GIT_CONFIG_COUNT'] = '1'\n"
        f"        env['GIT_CONFIG_KEY_0'] = 'url.file://{bare}.insteadOf'\n"
        "        env['GIT_CONFIG_VALUE_0'] = 'https://github.com/o/demo'\n"
        "        if cmd[0] == 'python3': cmd[0] = sys.executable\n"
        "        raise SystemExit(subprocess.call(cmd, env=env))\n"
    )
    fake_remote.chmod(0o755)
    monkeypatch.setattr(run, "remote", lambda *verb: [str(fake_remote), *verb])

    def start_check_story(host: str, cmd: str, *, ref: str | None = None) -> tuple[Story, str, str]:
        item: dict[str, Any] = {
            "id": "w",
            "worker": "builder",
            "repo": "o/demo",
            "brief": "Do work",
            "checks": [{"id": "c", "command": cmd, "host": host}],
        }
        if ref is not None:
            item["ref"] = ref
        st = setup_lane_story()
        st("drive.started", "lane-a", drive={"deliverable": "Check handoff", "items": [item]})
        s = st.state.seq
        return st, f"task-{s}.w", f"task-{s}.w.check.c"

    st_loc, w_loc, c_loc = start_check_story("local", probe("loc"))
    st_loc("run.ended", live_run(st_loc.state, w_loc), outcome="ok", result=reply, head=worker_sha)
    k, d = await run_job("chk-loc", st_loc.state, live_run(st_loc.state, c_loc), c_loc)
    assert k == "run.ended" and d["outcome"] == "ok" and not pwn.exists()
    assert (capture / "loc.res").read_text() == reply
    assert (capture / "loc.mode").read_text() == "0o600"
    assert (capture / "loc.head").read_text() == worker_sha
    assert (capture / "loc.marker").read_text() == "worker-local-commit"
    assert not Path((capture / "loc.path").read_text()).exists()
    assert not (home / "checkouts" / "chk-loc").exists()
    assert hosts.dep_evidence(st_loc.state, st_loc.state[c_loc])[0]["result"] == reply

    st_nc, w_nc, c_nc = start_check_story("local", probe("nc"))
    st_nc("run.ended", live_run(st_nc.state, w_nc), outcome="ok", result="no commit", head=main1)
    k, d = await run_job("chk-nc", st_nc.state, live_run(st_nc.state, c_nc), c_nc)
    assert k == "run.ended" and d["outcome"] == "ok"
    assert (capture / "nc.head").read_text() == main1 and (capture / "nc.marker").read_text() == "demo-main"

    monkeypatch.setitem(
        run.PROFILES,
        "hosts",
        run.PROFILES["hosts"] | {"box_checkout": str(tmp_path / "other-box"), "box_repo": "o/other"},
    )
    st_box, w_box, c_box = start_check_story("box", probe("box", check_no_url=True))
    st_box("run.ended", live_run(st_box.state, w_box), outcome="ok", result=reply, head=worker_sha)
    k, d = await run_job("chk-box", st_box.state, live_run(st_box.state, c_box), c_box)
    assert k == "run.ended" and d["outcome"] == "ok"
    assert (capture / "box.res").read_text() == reply
    assert (capture / "box.head").read_text() == worker_sha
    assert (capture / "box.marker").read_text() == "worker-local-commit"
    assert not Path((capture / "box.path").read_text()).exists()
    assert "--stdin" in json.loads(step_args_log.read_text().splitlines()[-1])

    baked = tmp_path / "box-baked"
    git("clone", "-q", str(bare), str(baked))
    monkeypatch.setitem(
        run.PROFILES,
        "hosts",
        run.PROFILES["hosts"] | {"box_checkout": str(baked), "box_repo": "o/demo"},
    )
    k, d = await run_job("chk-baked", st_box.state, live_run(st_box.state, c_box), c_box)
    assert k == "run.ended" and d["outcome"] == "ok"
    assert (capture / "box.cwd").read_text() == str(baked)
    assert (capture / "box.head").read_text() == worker_sha
    assert not Path((capture / "box.path").read_text()).exists()

    prose_with_sha = f"Head SHA: {worker_sha}\nCommit {worker_sha[:10]} ready"
    for host, tag in (("local", "nohead-loc"), ("box", "nohead-box")):
        st_nh, w_nh, c_nh = start_check_story(host, probe(tag))
        st_nh("run.ended", live_run(st_nh.state, w_nh), outcome="ok", result=prose_with_sha)
        k, d = await run_job(f"chk-{tag}", st_nh.state, live_run(st_nh.state, c_nh), c_nh)
        assert k == "run.ended" and d["outcome"] == "ok"
        assert (capture / f"{tag}.res").read_text() == prose_with_sha
        assert (capture / f"{tag}.head").read_text() == main2
        assert (capture / f"{tag}.marker").read_text() == "main-moved"

    ord_out = capture / "ord.env"
    ord_cmd = (
        "python3 -c 'import os, pathlib; "
        f'pathlib.Path({json.dumps(str(ord_out))}).write_text(str("CCU_RESULT" in os.environ))\''
    )
    ord_task = Task(
        id="task-ord",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="Plain job",
        role=hosts.JOB,
        needs={"command": ord_cmd, "host": "local"},
    )
    ord_run = Run(id="run-ord", wait=OWNER, role=hosts.JOB, about="task-ord", lane="lane-a", host="local")
    k, d = await run_job("ord-loc", State().put(ord_task, ord_run), "run-ord", "task-ord")
    assert k == "run.ended" and d["outcome"] == "ok" and ord_out.read_text() == "False"

    ran_bad = capture / "ran-bad"
    for host, eid in (("local", "chk-bad-loc"), ("box", "chk-bad-box")):
        st_bad, w_bad, c_bad = start_check_story(host, f"touch {ran_bad}")
        st_bad("run.ended", live_run(st_bad.state, w_bad), outcome="ok", result="ok", head="0" * 40)
        k, d = await run_job(eid, st_bad.state, live_run(st_bad.state, c_bad), c_bad)
        assert k == "run.ended" and d["outcome"] == "unstarted" and not ran_bad.exists()
        assert not (home / "checkouts" / eid).exists()


@pytest.mark.anyio
async def test_only_drive_work_items_record_and_push_head(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import shutil
    import subprocess
    import sys

    real_git = shutil.which("git")
    assert real_git is not None
    home = tmp_path / "home"
    home.mkdir()
    Log(home / "log.db").db.close()
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setattr(run.effects, "URL", "")
    monkeypatch.setattr(run, "verify_push_guard", lambda *a, **kw: asyncio.sleep(0))
    for k, v in (
        ("GIT_AUTHOR_NAME", "t"),
        ("GIT_AUTHOR_EMAIL", "t@t"),
        ("GIT_COMMITTER_NAME", "t"),
        ("GIT_COMMITTER_EMAIL", "t@t"),
    ):
        monkeypatch.setenv(k, v)

    def git(*argv: str) -> str:
        r = subprocess.run(
            [real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv],
            check=True,
            capture_output=True,
            text=True,
        )
        return r.stdout.strip()

    bare, pusher, clone = tmp_path / "demo.git", tmp_path / "pusher", tmp_path / "clone"
    git("init", "-q", "--bare", "-b", "main", str(bare))
    git("clone", "-q", str(bare), str(pusher))
    (pusher / "marker.txt").write_text("base\n")
    git("-C", str(pusher), "add", "marker.txt")
    git("-C", str(pusher), "commit", "-q", "-m", "initial")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main1 = git("-C", str(pusher), "rev-parse", "HEAD")
    git("clone", "-q", str(bare), str(clone))
    monkeypatch.setitem(run.REPOS, "o/demo", changes.Repo("o/demo", {}, clone))

    sha_file = tmp_path / "committed.sha"
    commit_py = (
        "import json, os, pathlib, subprocess; "
        f"g = {json.dumps(real_git)}; "
        "pathlib.Path('marker.txt').write_text(f\"local-{os.environ['CCU_RUN']}\\n\"); "
        "subprocess.run([g, 'add', 'marker.txt'], check=True); "
        "subprocess.run([g, 'commit', '-q', '-m', 'local'], check=True); "
        "sha = subprocess.check_output([g, 'rev-parse', 'HEAD'], text=True).strip(); "
        f"pathlib.Path({json.dumps(str(sha_file))}).write_text(sha); "
        "print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False, 'result': 'ok'}), flush=True)"
    )
    monkeypatch.setattr(run, "command", lambda *a, **kw: ([sys.executable, "-c", commit_py], b""))

    async def start_and_wait(eid: str, state: State, role: str, task_id: str) -> tuple[dict[str, Any], str]:
        sha_file.unlink(missing_ok=True)
        run_id = live_run(state, task_id)
        eff = Effect("run.start", {"run": run_id, "role": role, "about": task_id, "lane": "lane-a"})
        kind, _, started = await run.start(eid, eff, state)
        assert kind == "run.started"
        stream = Path(started["stream"])
        for _ in range(400):
            info = run.inspect_stream(stream)
            if info[3] is not None:
                done = run.ended_from(state[run_id], info, stream)
                assert done is not None
                return done[2], sha_file.read_text().strip()
            await asyncio.sleep(0.02)
        raise AssertionError(f"run {run_id} did not exit in time")

    ord_story = setup_lane_story()
    ord_story("lane.asked", "lane-a", text="Commit locally")
    ask_id = f"ask-{ord_story.state.seq}"
    ord_story("run.ended", ord_story.state["lane-a"].run, outcome="ok")
    ord_story("task", ask_id, brief="Commit locally and do not push", role="operator", repo="o/demo")
    ord_tid = f"task-{ord_story.state.seq}"
    ord_data, ord_sha = await start_and_wait("ord-task", ord_story.state, "operator", ord_tid)
    assert ord_data["outcome"] == "ok" and ord_sha != main1 and "head" not in ord_data
    assert git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines() == ["refs/heads/main"]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", ord_sha]).returncode != 0
    assert not (home / "checkouts" / "ord-task").exists()

    drv_story = setup_lane_story()
    drv_story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Verify head publication scope",
            "items": [
                {
                    "id": "w",
                    "worker": "operator",
                    "repo": "o/demo",
                    "brief": "Make a commit",
                    "verify": True,
                    "checks": [{"id": "c1", "command": "true"}],
                }
            ],
        },
    )
    s = drv_story.state.seq
    wid, cid, rid = f"task-{s}.w", f"task-{s}.w.check.c1", f"task-{s}.w.review"
    wrk_data, wrk_sha = await start_and_wait("drv-work", drv_story.state, "operator", wid)
    assert wrk_data["outcome"] == "ok" and wrk_sha != main1 and wrk_data["head"] == wrk_sha
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/drv-work") == wrk_sha

    drv_story("run.ended", live_run(drv_story.state, wid), outcome="ok", result="done", head=wrk_sha)
    drv_story("run.ended", live_run(drv_story.state, cid), outcome="ok", result="ok")
    rev_data, rev_sha = await start_and_wait("drv-rev", drv_story.state, "review", rid)
    assert rev_data["outcome"] == "ok" and rev_sha != main1 and "head" not in rev_data
    assert sorted(git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines()) == [
        "refs/heads/ccu/drv-work",
        "refs/heads/main",
    ]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", rev_sha]).returncode != 0


@pytest.mark.anyio
async def test_box_worker_records_and_pushes_exit_commit_for_its_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil
    import subprocess
    import sys

    real_git = shutil.which("git")
    assert real_git is not None
    home = tmp_path / "home"
    home.mkdir()
    Log(home / "log.db").db.close()
    (home / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setattr(run.effects, "URL", "")
    monkeypatch.setattr(run, "KEYS", {})
    for k, v in (
        ("GIT_AUTHOR_NAME", "t"),
        ("GIT_AUTHOR_EMAIL", "t@t"),
        ("GIT_COMMITTER_NAME", "t"),
        ("GIT_COMMITTER_EMAIL", "t@t"),
    ):
        monkeypatch.setenv(k, v)

    def git(*argv: str) -> str:
        r = subprocess.run(
            [real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv],
            check=True,
            capture_output=True,
            text=True,
        )
        return r.stdout.strip()

    bare, pusher = tmp_path / "demo.git", tmp_path / "pusher"
    git("init", "-q", "--bare", "-b", "main", str(bare))
    git("clone", "-q", str(bare), str(pusher))
    (pusher / "marker.txt").write_text("base\n")
    git("-C", str(pusher), "add", "marker.txt")
    git("-C", str(pusher), "commit", "-q", "-m", "initial")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main1 = git("-C", str(pusher), "rev-parse", "HEAD")

    box_home_file = tmp_path / "box-home.txt"
    capture = tmp_path / "cap"
    capture.mkdir()
    fake_remote = tmp_path / "fake-cc-remote"
    fake_remote.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys\n"
        "args = sys.argv[1:]\n"
        "if args[:2] == ['pool', 'claim']:\n"
        "    print(json.dumps({'machine': 'bx-1', 'workspace': 'ws-1'}))\n"
        "elif args[:1] == ['status']:\n"
        "    print(json.dumps({'workspaces': [{'name': 'ws-1'}]}))\n"
        "elif args[:2] == ['keys', 'push'] or args[:1] == ['destroy']:\n"
        "    pass\n"
        "elif args[:1] == ['step']:\n"
        "    cmd = args[args.index('--') + 1 :]\n"
        "    if cmd[:2] == ['uv', 'tool']:\n"
        "        raise SystemExit(0)\n"
        "    env = {k: v for k, v in os.environ.items() if not k.startswith('CCU_')}\n"
        f"    env['HOME'] = open({json.dumps(str(box_home_file))}).read().strip()\n"
        "    env['GIT_CONFIG_NOSYSTEM'] = '1'\n"
        "    env['GIT_CONFIG_COUNT'] = '1'\n"
        f"    env['GIT_CONFIG_KEY_0'] = 'url.file://{bare}.insteadOf'\n"
        "    env['GIT_CONFIG_VALUE_0'] = 'https://github.com/o/demo'\n"
        "    if cmd[0] == 'python3': cmd[0] = sys.executable\n"
        "    raise SystemExit(subprocess.call(cmd, env=env, cwd=env['HOME']))\n"
    )
    fake_remote.chmod(0o755)
    monkeypatch.setattr(run, "remote", lambda *verb: [str(fake_remote), *verb])

    def set_box_home(name: str, *, clone_rel: str | None = None) -> Path:
        bh = tmp_path / f"box-{name}"
        bh.mkdir()
        if clone_rel is not None:
            dest = bh / clone_rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            git("clone", "-q", str(bare), str(dest))
        box_home_file.write_text(str(bh))
        return bh

    async def wait_exit(stream: Path, r: Run) -> tuple[str, dict[str, Any]]:
        for _ in range(400):
            info = run.inspect_stream(stream)
            if info[3] is not None:
                done = run.ended_from(r, info, stream)
                assert done is not None
                return done[0], done[2]
            await asyncio.sleep(0.02)
        raise AssertionError(f"run {r.id} did not exit in time")

    async def run_box_work(
        eid: str,
        worker_py: str,
        *,
        role: str = "builder",
        repo_name: str | None = "o/demo",
        check_cmd: str = "true",
    ) -> tuple[Story, str, str, Path, dict[str, Any]]:
        monkeypatch.setattr(run, "command", lambda *a, **kw: ([sys.executable, "-c", worker_py], b""))
        item: dict[str, Any] = {
            "id": "w",
            "worker": role,
            "brief": "Do box work",
            "checks": [{"id": "c", "command": check_cmd, "host": "box"}],
        }
        if repo_name is not None:
            item["repo"] = repo_name
        st = setup_lane_story()
        st("drive.started", "lane-a", drive={"deliverable": "Box head handoff", "items": [item]})
        s = st.state.seq
        wid, cid = f"task-{s}.w", f"task-{s}.w.check.c"
        run_id = live_run(st.state, wid)
        eff = Effect("run.start", {"run": run_id, "role": role, "about": wid, "lane": "lane-a"})
        kind, _, started = await run.start(eid, eff, st.state)
        assert kind == "run.started"
        stream = Path(started["stream"])
        ek, data = await wait_exit(stream, st.state[run_id])
        assert ek == "run.ended"
        return st, wid, cid, stream, data

    def commit_worker(
        rel: str,
        content: str,
        *,
        push_ref: str | None = None,
        reply: str = "box reply",
        expect: tuple[str, str] | None = None,
    ) -> str:
        push = f"subprocess.run([g, 'push', '-q', 'origin', 'HEAD:{push_ref}'], check=True); " if push_ref else ""
        check = f"assert pathlib.Path({expect[0]!r}).read_text() == {expect[1]!r}; " if expect else ""
        return (
            "import json, os, pathlib, subprocess; "
            f"g = {json.dumps(real_git)}; "
            f"assert pathlib.Path.cwd().resolve() == (pathlib.Path(os.environ['HOME']) / {json.dumps(rel)}).resolve(); "
            f"{check}"
            f"pathlib.Path('marker.txt').write_text({json.dumps(content)}); "
            "subprocess.run([g, 'add', 'marker.txt'], check=True); "
            "subprocess.run([g, 'commit', '-q', '-m', 'box-commit'], check=True); "
            f"{push}"
            f"print(json.dumps({{'type': 'result', 'subtype': 'success', 'is_error': False, 'result': {reply!r}}}), "
            "flush=True)"
        )

    probe_cmd = (
        "python3 -c 'import os, pathlib, subprocess; "
        'p = pathlib.Path(os.environ["CCU_RESULT"]); '
        f"d = pathlib.Path({json.dumps(str(capture))}); "
        '(d / "chk.res").write_text(p.read_text()); '
        'hd = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(); '
        '(d / "chk.head").write_text(hd); '
        '(d / "chk.marker").write_text(pathlib.Path("marker.txt").read_text().strip())\''
    )

    bh_baked = set_box_home("baked", clone_rel="baked")
    baked_hosts = run.PROFILES["hosts"] | {"box_checkout": "~/baked", "box_repo": "o/demo"}
    monkeypatch.setitem(run.PROFILES, "hosts", baked_hosts)
    st, wid, cid, stream, data = await run_box_work(
        "bx-unpushed",
        commit_worker("baked", "box-worker-commit\n", reply="box deliverable"),
        check_cmd=probe_cmd,
    )
    worker_sha = git("-C", str(bh_baked / "baked"), "rev-parse", "HEAD")
    assert data["outcome"] == "ok" and worker_sha != main1 and data["head"] == worker_sha
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/bx-unpushed") == worker_sha

    async def never() -> None:
        await asyncio.Future()

    raw = stream.read_bytes()
    before_exit = raw.rindex(b'{"type":"ccu.exit"')
    for off in (0, before_exit):
        with stream.open("rb") as fh:
            ak, _, adata = await run.appended(fh, st.state[live_run(st.state, wid)], off, never)
        assert ak == "run.ended" and adata["head"] == worker_sha

    (pusher / "marker.txt").write_text("main-moved\n")
    git("-C", str(pusher), "commit", "-q", "-am", "advance main")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main2 = git("-C", str(pusher), "rev-parse", "HEAD")

    st("run.ended", live_run(st.state, wid), outcome="ok", result="box deliverable", head=worker_sha)
    set_box_home("check", clone_rel="baked")
    chk_run = live_run(st.state, cid)
    chk_eff = Effect("run.start", {"run": chk_run, "role": hosts.JOB, "about": cid, "lane": "lane-a"})
    ck, _, cstart = await run.start("bx-chk", chk_eff, st.state)
    assert ck == "run.started"
    ek, edata = await wait_exit(Path(cstart["stream"]), st.state[chk_run])
    assert ek == "run.ended" and edata["outcome"] == "ok"
    assert (capture / "chk.head").read_text() == worker_sha
    assert (capture / "chk.marker").read_text() == "box-worker-commit"
    assert (capture / "chk.res").read_text() == "box deliverable"

    bh_rote = set_box_home("rote")
    other_hosts = run.PROFILES["hosts"] | {"box_checkout": "~/other", "box_repo": "o/other"}
    monkeypatch.setitem(run.PROFILES, "hosts", other_hosts)
    st_rote, wid_rote, _, stream_rote, rote_data = await run_box_work(
        "bx-rote",
        commit_worker("box/demo", "rote-commit\n"),
        role="rote",
        repo_name="o/demo",
    )
    rote_sha = git("-C", str(bh_rote / "box" / "demo"), "rev-parse", "HEAD")
    assert rote_data["outcome"] == "ok" and rote_sha != main2 and rote_data["head"] == rote_sha
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/bx-rote") == rote_sha

    (bh_rote / "box" / "demo" / "keep.txt").write_text("kept-work\n")
    rote_run1 = live_run(st_rote.state, wid_rote)
    st_rote("run.started", rote_run1, stream=str(stream_rote), host="bx-1", workspace="ws-1")
    st_rote.at = 10.0
    st_rote("run.ended", rote_run1, outcome="lost", result="dropped")
    rote_run2 = live_run(st_rote.state, wid_rote)

    async def ended_step(box_host: str, step: str) -> tuple[str, str]:
        return "ended", "1"

    monkeypatch.setattr(run, "step_state", ended_step)
    kept_py = commit_worker("box/demo", "kept-commit\n", expect=("keep.txt", "kept-work\n"))
    monkeypatch.setattr(run, "command", lambda *a, **kw: ([sys.executable, "-c", kept_py], b""))
    kept_eff = Effect("run.start", {"run": rote_run2, "role": "rote", "about": wid_rote, "lane": "lane-a"})
    kk, _, kstart = await run.start("bx-kept", kept_eff, st_rote.state)
    assert kk == "run.started"
    assert json.loads(Path(kstart["stream"]).read_bytes().splitlines()[0]).get("kept") is True
    kek, kept_data = await wait_exit(Path(kstart["stream"]), st_rote.state[rote_run2])
    kept_sha = git("-C", str(bh_rote / "box" / "demo"), "rev-parse", "HEAD")
    assert kek == "run.ended" and kept_data["outcome"] == "ok" and kept_data["head"] == kept_sha
    assert git("-C", str(bh_rote / "box" / "demo"), "rev-parse", "HEAD~1") == rote_sha
    assert (bh_rote / "box" / "demo" / "keep.txt").read_text() == "kept-work\n"
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/bx-kept") == kept_sha

    set_box_home("nocommit", clone_rel="baked")
    monkeypatch.setitem(run.PROFILES, "hosts", baked_hosts)
    noop_py = "import json; print(json.dumps({'type':'result','subtype':'success','is_error':False,'result':'ok'}))"
    _, _, _, _, nc_data = await run_box_work("bx-nocommit", noop_py)
    assert nc_data["outcome"] == "ok" and nc_data["head"] == main2
    assert subprocess.run([real_git, "-C", str(bare), "rev-parse", "refs/heads/ccu/bx-nocommit"]).returncode != 0

    bh_pushed = set_box_home("pushed", clone_rel="baked")
    _, _, _, _, pushed_data = await run_box_work(
        "bx-pushed",
        commit_worker("baked", "already-pushed\n", push_ref="refs/heads/already-pushed"),
    )
    pushed_sha = git("-C", str(bh_pushed / "baked"), "rev-parse", "HEAD")
    assert pushed_data["outcome"] == "ok" and pushed_data["head"] == pushed_sha
    assert git("-C", str(bare), "rev-parse", "refs/heads/already-pushed") == pushed_sha
    assert subprocess.run([real_git, "-C", str(bare), "rev-parse", "refs/heads/ccu/bx-pushed"]).returncode != 0

    set_box_home("nocheckout")
    monkeypatch.setitem(run.PROFILES, "hosts", run.PROFILES["hosts"] | {"box_checkout": "", "box_repo": ""})
    prose_py = (
        "import json; print(json.dumps({'type':'result','subtype':'success','is_error':False,"
        f"'result': 'Head SHA: {worker_sha}'}}))"
    )
    _, _, _, _, nh_data = await run_box_work("bx-nohead", prose_py, repo_name=None)
    assert nh_data["outcome"] == "ok" and "head" not in nh_data

    set_box_home("silent", clone_rel="baked")
    monkeypatch.setitem(run.PROFILES, "hosts", baked_hosts)
    silent_py = "import sys; print('launch boom', file=sys.stderr); sys.exit(1)"
    _, _, _, _, sil_data = await run_box_work("bx-silent", silent_py)
    assert sil_data["outcome"] == "unstarted" and "head" not in sil_data
    assert subprocess.run([real_git, "-C", str(bare), "rev-parse", "refs/heads/ccu/bx-silent"]).returncode != 0


@pytest.mark.anyio
async def test_only_box_drive_work_items_record_and_push_head(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import shutil
    import subprocess
    import sys

    real_git = shutil.which("git")
    assert real_git is not None
    home = tmp_path / "home"
    home.mkdir()
    Log(home / "log.db").db.close()
    (home / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(run, "HOME", home)
    monkeypatch.setattr(run.effects, "HOME", home)
    monkeypatch.setattr(run.effects, "URL", "")
    monkeypatch.setattr(run, "KEYS", {})
    for k, v in (
        ("GIT_AUTHOR_NAME", "t"),
        ("GIT_AUTHOR_EMAIL", "t@t"),
        ("GIT_COMMITTER_NAME", "t"),
        ("GIT_COMMITTER_EMAIL", "t@t"),
    ):
        monkeypatch.setenv(k, v)

    def git(*argv: str) -> str:
        r = subprocess.run(
            [real_git, "-c", "user.name=t", "-c", "user.email=t@t", *argv],
            check=True,
            capture_output=True,
            text=True,
        )
        return r.stdout.strip()

    bare, pusher = tmp_path / "demo.git", tmp_path / "pusher"
    git("init", "-q", "--bare", "-b", "main", str(bare))
    git("clone", "-q", str(bare), str(pusher))
    (pusher / "marker.txt").write_text("base\n")
    git("-C", str(pusher), "add", "marker.txt")
    git("-C", str(pusher), "commit", "-q", "-m", "initial")
    git("-C", str(pusher), "push", "-q", "origin", "main")
    main1 = git("-C", str(pusher), "rev-parse", "HEAD")

    box_home_file = tmp_path / "box-home.txt"
    sha_file, cwd_file = tmp_path / "committed.sha", tmp_path / "committed.cwd"
    fake_remote = tmp_path / "fake-cc-remote"
    fake_remote.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys\n"
        "args = sys.argv[1:]\n"
        "if args[:2] == ['pool', 'claim']:\n"
        "    print(json.dumps({'machine': 'bx-1', 'workspace': 'ws-1'}))\n"
        "elif args[:2] == ['keys', 'push'] or args[:1] == ['destroy']:\n"
        "    pass\n"
        "elif args[:1] == ['step']:\n"
        "    cmd = args[args.index('--') + 1 :]\n"
        "    if cmd[:2] == ['uv', 'tool']:\n"
        "        raise SystemExit(0)\n"
        "    env = {k: v for k, v in os.environ.items() if not k.startswith('CCU_')}\n"
        f"    env['HOME'] = open({json.dumps(str(box_home_file))}).read().strip()\n"
        "    env['GIT_CONFIG_NOSYSTEM'] = '1'\n"
        "    env['GIT_CONFIG_COUNT'] = '1'\n"
        f"    env['GIT_CONFIG_KEY_0'] = 'url.file://{bare}.insteadOf'\n"
        "    env['GIT_CONFIG_VALUE_0'] = 'https://github.com/o/demo'\n"
        "    if cmd[0] == 'python3': cmd[0] = sys.executable\n"
        "    raise SystemExit(subprocess.call(cmd, env=env, cwd=env['HOME']))\n"
    )
    fake_remote.chmod(0o755)
    monkeypatch.setattr(run, "remote", lambda *verb: [str(fake_remote), *verb])
    baked_hosts = run.PROFILES["hosts"] | {"box_checkout": "~/baked", "box_repo": "o/demo"}
    monkeypatch.setitem(run.PROFILES, "hosts", baked_hosts)

    commit_py = (
        "import json, os, pathlib, subprocess; "
        f"g = {json.dumps(real_git)}; "
        f"pathlib.Path({json.dumps(str(cwd_file))}).write_text(str(pathlib.Path.cwd().resolve())); "
        "pathlib.Path('marker.txt').write_text(f\"box-{os.environ['CCU_RUN']}\\n\"); "
        "subprocess.run([g, 'add', 'marker.txt'], check=True); "
        "subprocess.run([g, 'commit', '-q', '-m', 'box-local'], check=True); "
        "sha = subprocess.check_output([g, 'rev-parse', 'HEAD'], text=True).strip(); "
        f"pathlib.Path({json.dumps(str(sha_file))}).write_text(sha); "
        "print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False, 'result': 'ok'}), flush=True)"
    )
    monkeypatch.setattr(run, "command", lambda *a, **kw: ([sys.executable, "-c", commit_py], b""))

    def fresh_box(name: str, *, clone: bool = True) -> Path:
        bh = tmp_path / f"box-{name}"
        bh.mkdir()
        if clone:
            git("clone", "-q", str(bare), str(bh / "baked"))
        box_home_file.write_text(str(bh))
        return bh

    async def start_and_wait(eid: str, state: State, role: str, task_id: str) -> tuple[dict[str, Any], str]:
        sha_file.unlink(missing_ok=True)
        cwd_file.unlink(missing_ok=True)
        run_id = live_run(state, task_id)
        eff = Effect("run.start", {"run": run_id, "role": role, "about": task_id, "lane": "lane-a"})
        kind, _, started = await run.start(eid, eff, state)
        assert kind == "run.started"
        stream = Path(started["stream"])
        for _ in range(400):
            info = run.inspect_stream(stream)
            if info[3] is not None:
                done = run.ended_from(state[run_id], info, stream)
                assert done is not None
                return done[2], sha_file.read_text().strip() if sha_file.is_file() else ""
            await asyncio.sleep(0.02)
        raise AssertionError(f"run {run_id} did not exit in time")

    bh_ord = fresh_box("ord")
    ord_story = setup_lane_story()
    ord_story("lane.asked", "lane-a", text="Commit on box")
    ask_id = f"ask-{ord_story.state.seq}"
    ord_story("run.ended", ord_story.state["lane-a"].run, outcome="ok")
    ord_story("task", ask_id, brief="Commit on box and do not push", role="builder", repo="o/demo")
    ord_tid = f"task-{ord_story.state.seq}"
    ord_data, ord_sha = await start_and_wait("box-ord", ord_story.state, "builder", ord_tid)
    assert cwd_file.read_text() == str((bh_ord / "baked").resolve())
    assert ord_data["outcome"] == "ok" and ord_sha != main1 and "head" not in ord_data
    assert git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines() == ["refs/heads/main"]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", ord_sha]).returncode != 0

    bh_other = fresh_box("ord-other", clone=False)
    other_hosts = run.PROFILES["hosts"] | {"box_checkout": "~/other", "box_repo": "o/other"}
    monkeypatch.setitem(run.PROFILES, "hosts", other_hosts)
    other_story = setup_lane_story()
    other_story("lane.asked", "lane-a", text="Commit on other repo box")
    other_ask = f"ask-{other_story.state.seq}"
    other_story("run.ended", other_story.state["lane-a"].run, outcome="ok")
    other_story("task", other_ask, brief="Commit on other repo and do not push", role="builder", repo="o/demo")
    other_tid = f"task-{other_story.state.seq}"
    other_data, other_sha = await start_and_wait("box-ord-other", other_story.state, "builder", other_tid)
    assert cwd_file.read_text() == str((bh_other / "box" / "demo").resolve())
    assert other_data["outcome"] == "ok" and other_sha != main1 and "head" not in other_data
    assert git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines() == ["refs/heads/main"]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", other_sha]).returncode != 0
    monkeypatch.setitem(run.PROFILES, "hosts", baked_hosts)

    bh_job = fresh_box("job")
    job_cmd = "echo job-local > marker.txt && git add marker.txt && git commit -q -m job-local"
    job_task = Task(
        id="task-job",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="Plain box job",
        role=hosts.JOB,
        repo="o/demo",
        needs={"command": job_cmd, "host": "box"},
    )
    job_run = Run(id="run-job", wait=OWNER, role=hosts.JOB, about="task-job", lane="lane-a")
    job_eff = Effect("run.start", {"run": "run-job", "role": hosts.JOB, "about": "task-job", "lane": "lane-a"})
    job_state = State().put(job_task, job_run)
    jk, _, jstart = await run.start("box-job", job_eff, job_state)
    assert jk == "run.started"
    for _ in range(400):
        jinfo = run.inspect_stream(Path(jstart["stream"]))
        if jinfo[3] is not None:
            jdone = run.ended_from(job_run, jinfo, Path(jstart["stream"]))
            assert jdone is not None and jdone[2]["outcome"] == "ok" and "head" not in jdone[2]
            break
        await asyncio.sleep(0.02)
    else:
        raise AssertionError("box job did not exit in time")
    job_sha = git("-C", str(bh_job / "baked"), "rev-parse", "HEAD")
    assert job_sha != main1
    assert git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines() == ["refs/heads/main"]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", job_sha]).returncode != 0

    bh_work = fresh_box("work")
    drv_story = setup_lane_story()
    drv_story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Verify box head publication scope",
            "items": [
                {
                    "id": "w",
                    "worker": "builder",
                    "repo": "o/demo",
                    "brief": "Make a box commit",
                    "verify": "builder",
                    "checks": [{"id": "c1", "command": "true"}],
                }
            ],
        },
    )
    s = drv_story.state.seq
    wid, cid, rid = f"task-{s}.w", f"task-{s}.w.check.c1", f"task-{s}.w.review"
    wrk_data, wrk_sha = await start_and_wait("box-work", drv_story.state, "builder", wid)
    assert cwd_file.read_text() == str((bh_work / "baked").resolve())
    assert wrk_data["outcome"] == "ok" and wrk_sha != main1 and wrk_data["head"] == wrk_sha
    assert git("-C", str(bare), "rev-parse", "refs/heads/ccu/box-work") == wrk_sha

    drv_story("run.ended", live_run(drv_story.state, wid), outcome="ok", result="done", head=wrk_sha)
    drv_story("run.ended", live_run(drv_story.state, cid), outcome="ok", result="ok")
    bh_rev = fresh_box("rev")
    rev_data, rev_sha = await start_and_wait("box-rev", drv_story.state, "builder", rid)
    assert cwd_file.read_text() == str((bh_rev / "baked").resolve())
    assert rev_data["outcome"] == "ok" and rev_sha != main1 and "head" not in rev_data
    assert sorted(git("-C", str(bare), "for-each-ref", "--format=%(refname)").splitlines()) == [
        "refs/heads/ccu/box-work",
        "refs/heads/main",
    ]
    assert subprocess.run([real_git, "-C", str(bare), "cat-file", "-e", rev_sha]).returncode != 0


@pytest.mark.anyio
async def test_detach_cleans_up_checkout_before_exit_marker_and_preserves_exit_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import shutil
    import subprocess
    import sys

    real_git = shutil.which("git")
    assert real_git is not None
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(run, "HOME", home)
    bare, pusher, clone = tmp_path / "r.git", tmp_path / "p", tmp_path / "c"
    env_git = os.environ | {
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
    }
    subprocess.run([real_git, "init", "-q", "--bare", "-b", "main", str(bare)], check=True, env=env_git)
    subprocess.run([real_git, "clone", "-q", str(bare), str(pusher)], check=True, env=env_git)
    (pusher / "f").write_text("x\n")
    subprocess.run([real_git, "-C", str(pusher), "add", "f"], check=True, env=env_git)
    subprocess.run([real_git, "-C", str(pusher), "commit", "-q", "-m", "init"], check=True, env=env_git)
    subprocess.run([real_git, "-C", str(pusher), "push", "-q", "origin", "main"], check=True, env=env_git)
    subprocess.run([real_git, "clone", "-q", str(bare), str(clone)], check=True, env=env_git)

    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "git"
    shim.write_text(
        f'#!/bin/sh\ncase " $* " in *" worktree remove "*) sleep 0.25 ;; esac\nexec {json.dumps(real_git)} "$@"\n'
    )
    shim.chmod(0o755)
    slow_env = os.environ | {"PATH": f"{shim_dir}{os.pathsep}{os.environ.get('PATH', '')}"}

    for code in (0, 42):
        eid = f"tidy-{code}"
        tree = await run.checkout(eid, clone, "o/r")
        stream, gate = home / f"{eid}.jsonl", home / f"{eid}.pid"
        stream.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        run.detach([sys.executable, "-c", f"import sys; sys.exit({code})"], stream, b"", gate, slow_env, [tree])
        exited = None
        for _ in range(400):
            if (exited := run.inspect_stream(stream)[3]) is not None:
                break
            await asyncio.sleep(0.01)
        assert exited is not None and exited["code"] == code
        assert not tree.exists() and not tree.parent.exists()
        wt = subprocess.check_output([real_git, "-C", str(clone), "worktree", "list"], text=True).splitlines()
        assert len(wt) == 1


@pytest.mark.anyio
async def test_unstarted_check_neither_passes_nor_reworks_and_revise_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell host.release".split(), noop)
    db = tmp_path / "unstarted-check.db"
    d = Daemon(Log(db), execs, now=lambda: 100.0)
    try:
        d.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        d.submit("lane.configured", "lane-a", {"channel": "C1"})
        ans = d.answer(
            {
                "kind": "drive.started",
                "subject": "lane-a",
                "data": {
                    "drive": {
                        "deliverable": "Unstarted check semantics",
                        "items": [
                            {
                                "id": "w1",
                                "worker": "builder",
                                "brief": "Main work",
                                "criteria": [
                                    {"text": "C1", "check": "c1"},
                                    {"text": "C2", "check": "c2"},
                                    {"text": "R"},
                                ],
                                "checks": [
                                    {"id": "c1", "command": "echo check1"},
                                    {"id": "c2", "command": "echo check2"},
                                ],
                                "teardown": "td",
                                "max_rework": 2,
                            },
                            {"id": "succ", "worker": "builder", "brief": "After w1", "after": ["w1"]},
                            {"id": "td", "worker": "operator", "brief": "Cleanup w1", "after": ["w1"]},
                            {
                                "id": "w2",
                                "worker": "builder",
                                "brief": "Pending revise target",
                                "checks": [{"id": "c1", "command": "echo old"}],
                            },
                            {
                                "id": "w3",
                                "worker": "builder",
                                "brief": "Genuine failure target",
                                "checks": [{"id": "c1", "command": "false"}],
                            },
                        ],
                    }
                },
            }
        )
        ask_id, t = ans["ask"], ans["tasks"]
        w1, succ, td, w2, w3 = t["w1"], t["succ"], t["td"], t["w2"], t["w3"]
        c1, c2, rev = f"{w1}.check.c1", f"{w1}.check.c2", f"{w1}.review"

        head_sha = "a" * 40
        w1_run = live_run(d.state, w1)
        d.submit("run.ended", w1_run, {"outcome": "ok", "result": "deliverable", "head": head_sha})
        assert d.state[w1_run].head == head_sha
        assert d.state["lane-a"].run is None

        r1 = live_run(d.state, c1)
        d.submit("run.ended", r1, {"outcome": "unstarted", "result": "checkout exited 128"})
        r2 = live_run(d.state, c1)
        assert r2 != r1 and d.state[c1].open and d.state[w1].needs["reworks"] == 0 and not d.state[w1].open

        d.submit("run.ended", r2, {"outcome": "unstarted", "result": "checkout exited 128"})
        assert not d.state[w1].open and d.state[w1].outcome == "ok"
        assert d.state[w1].needs["reworks"] == 0 and "failures" not in d.state[w1].needs
        assert d.state[c1].outcome == "unstarted" and d.state[c1].why == "checkout exited 128"
        assert d.state[c2].outcome == "unstarted" and d.state[rev].outcome == "unstarted"
        assert d.state[succ].open and hosts.blocked_by(d.state, d.state[succ]) == {rev: "unstarted"}
        assert any(r.about == td for r in d.state.live(Run))
        assert d.state["lane-a"].run is not None

        d.submit("run.ended", live_run(d.state, td), {"outcome": "ok", "result": "cleaned"})
        rv = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {
                    "revise": {
                        "items": [
                            {
                                "id": "w1",
                                "checks": [
                                    {"id": "c1", "command": "echo fixed"},
                                    {"id": "c2", "command": "echo check2"},
                                ],
                            }
                        ]
                    }
                },
            }
        )
        assert "seq" in rv and not d.state[w1].open and d.state[w1].needs["reworks"] == 0
        assert d.state[c1].open and d.state[c2].open and d.state[rev].open
        d.submit("run.ended", live_run(d.state, c1), {"outcome": "ok", "result": "ok"})
        d.submit("run.ended", live_run(d.state, c2), {"outcome": "ok", "result": "ok"})
        d.submit("run.ended", live_run(d.state, rev), {"outcome": "ok", "result": _verdict(True, "R")})
        assert any(r.about == succ for r in d.state.live(Run))

        d.submit("run.ended", live_run(d.state, w2), {"outcome": "ok", "result": "w2 done"})
        w2c = f"{w2}.check.c1"
        d.submit("run.ended", live_run(d.state, w2c), {"outcome": "unstarted", "result": "first miss"})
        w2r2 = live_run(d.state, w2c)
        rv2 = d.answer(
            {
                "kind": "drive.revised",
                "subject": ask_id,
                "data": {"revise": {"items": [{"id": "w2", "checks": [{"id": "c1", "command": "echo new"}]}]}},
            }
        )
        assert "seq" in rv2 and "pending" in d.state[w2].needs
        d.submit("run.ended", w2r2, {"outcome": "unstarted", "result": "second miss"})
        assert d.state[w2c].open and d.state[w2c].needs["command"] == "echo new"
        assert "pending" not in d.state[w2].needs

        d.submit("run.ended", live_run(d.state, w3), {"outcome": "ok", "result": "w3 done"})
        d.submit("run.ended", live_run(d.state, f"{w3}.check.c1"), {"outcome": "failed", "result": "exit 1"})
        assert d.state[w3].open and d.state[w3].needs["reworks"] == 1

        assert d.state.defects == {}
        assert Log(db).replay() == d.state
        assert Log(db).replay(rebuild=True) == d.state
    finally:
        for task in list(d.running):
            task.cancel()
        if d.running:
            await asyncio.gather(*list(d.running), return_exceptions=True)
        if d.timer:
            d.timer.cancel()
        d.log.db.close()


def test_unstarted_review_neither_passes_nor_reworks_and_revise_recovers() -> None:
    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Unstarted review semantics",
            "items": [
                {
                    "id": "w1",
                    "worker": "builder",
                    "brief": "Main work",
                    "criteria": [{"text": "R1"}],
                    "teardown": "td",
                    "max_rework": 2,
                },
                {"id": "succ", "worker": "builder", "brief": "After w1", "after": ["w1"]},
                {"id": "td", "worker": "operator", "brief": "Cleanup w1", "after": ["w1"]},
                {"id": "w2", "worker": "builder", "brief": "Pending revise target", "criteria": [{"text": "Old"}]},
            ],
        },
    )
    s = story.state.seq
    ask_id = f"ask-{s}"
    w1, rev, succ, td, w2, w2r = (
        f"task-{s}.w1",
        f"task-{s}.w1.review",
        f"task-{s}.succ",
        f"task-{s}.td",
        f"task-{s}.w2",
        f"task-{s}.w2.review",
    )

    story("run.ended", live_run(story.state, w1), outcome="ok", result="deliverable")
    assert story.state["lane-a"].run is None
    r1 = live_run(story.state, rev)
    story("run.ended", r1, outcome="unstarted", result="unstarted: spawn error")
    r2 = live_run(story.state, rev)
    assert r2 != r1 and story.state[rev].open and story.state[w1].needs["reworks"] == 0 and not story.state[w1].open

    eff = story("run.ended", r2, outcome="unstarted", result="unstarted: spawn error")
    assert not any(e.data["about"] == w1 for e in eff if e.kind == "run.start")
    assert not story.state[w1].open and story.state[w1].outcome == "ok"
    assert story.state[w1].needs["reworks"] == 0 and "failures" not in story.state[w1].needs
    assert story.state[rev].outcome == "unstarted" and story.state[rev].why == "unstarted: spawn error"
    assert story.state[succ].open and hosts.blocked_by(story.state, story.state[succ]) == {rev: "unstarted"}
    assert any(r.about == td for r in story.state.live(Run)) and story.state["lane-a"].run is not None

    story("run.ended", live_run(story.state, td), outcome="ok", result="cleaned")
    story("drive.revised", ask_id, revise={"items": [{"id": "w1", "criteria": [{"text": "R1 revised"}]}]})
    assert not story.state[w1].open and story.state[w1].needs["reworks"] == 0 and story.state[rev].open
    story("run.ended", live_run(story.state, rev), outcome="ok", result=_verdict(True))
    assert any(r.about == succ for r in story.state.live(Run))

    story("run.ended", live_run(story.state, w2), outcome="ok", result="w2 done")
    story("run.ended", live_run(story.state, w2r), outcome="unstarted", result="first miss")
    w2_r2 = live_run(story.state, w2r)
    story("drive.revised", ask_id, revise={"items": [{"id": "w2", "criteria": [{"text": "New"}]}]})
    assert "pending" in story.state[w2].needs
    story("run.ended", w2_r2, outcome="unstarted", result="second miss")
    assert story.state[w2r].open and "New" in story.state[w2r].brief and "pending" not in story.state[w2].needs
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_no_start_review_lease_expiries_do_not_rework_completed_work() -> None:
    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "No-start review lease expiry semantics",
            "items": [
                {
                    "id": "w1",
                    "worker": "builder",
                    "brief": "Main work",
                    "criteria": [{"text": "R1"}],
                    "teardown": "td",
                    "max_rework": 2,
                },
                {"id": "succ", "worker": "builder", "brief": "After w1", "after": ["w1"]},
                {"id": "td", "worker": "operator", "brief": "Cleanup w1", "after": ["w1"]},
            ],
        },
    )
    s = story.state.seq
    ask_id = f"ask-{s}"
    w1, rev, succ, td = f"task-{s}.w1", f"task-{s}.w1.review", f"task-{s}.succ", f"task-{s}.td"

    story("run.ended", live_run(story.state, w1), outcome="ok", result="deliverable")
    r1 = live_run(story.state, rev)
    assert story.state[r1].stream is None
    story.at = story.state[r1].wait.deadline
    story("deadline.fired", r1, deadline=story.at)
    r2 = live_run(story.state, rev)
    assert r2 != r1 and story.state[r1].outcome == "lost" and story.state[r2].stream is None
    assert story.state[rev].open and not story.state[w1].open and story.state[w1].needs["reworks"] == 0

    story.at = story.state[r2].wait.deadline
    eff = story("deadline.fired", r2, deadline=story.at)
    assert story.state[r2].outcome == "lost" and story.state[r2].result == "lost: run never started"
    assert not any(e.data["about"] == w1 for e in eff if e.kind == "run.start")
    assert not story.state[w1].open and story.state[w1].outcome == "ok"
    assert story.state[w1].needs["reworks"] == 0 and "failures" not in story.state[w1].needs
    assert not story.state[rev].open and story.state[rev].outcome == "lost"
    assert story.state[rev].why == "lost: run never started"
    assert story.state[succ].open and hosts.blocked_by(story.state, story.state[succ]) == {rev: "lost"}
    assert any(r.about == td for r in story.state.live(Run)) and story.state["lane-a"].run is not None

    story("run.ended", live_run(story.state, td), outcome="ok", result="cleaned")
    story("drive.revised", ask_id, revise={"items": [{"id": "w1", "criteria": [{"text": "R1 revised"}]}]})
    assert not story.state[w1].open and story.state[w1].needs["reworks"] == 0 and story.state[rev].open
    story("run.ended", live_run(story.state, rev), outcome="ok", result=_verdict(True))
    assert any(r.about == succ for r in story.state.live(Run))
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_structured_failed_reasons_exclude_passing_reasons_and_fail_closed() -> None:
    review_task = Task(
        id="task-1.x.review",
        wait=OWNER,
        ask="ask-1",
        lane="lane-a",
        brief="Review x",
        role="review",
        needs={"node": "review", "criteria": [{"id": "c1", "text": "fast"}, {"id": "c2", "text": "tested"}]},
    )

    mixed = (
        "Findings summary.\n```json:ccu-verdict\n"
        + json.dumps(
            {
                "verdict": "fail",
                "reasons": ["c1: p99=9ms verified over 10k ops"],
                "failed": ["c2: missing teardown regression test"],
            }
        )
        + "\n```"
    )
    ok, summary, fails = drive.evaluate_verdict(review_task, mixed)
    assert ok is False
    assert summary == "c2: missing teardown regression test"
    assert fails == [
        {"id": "review", "kind": "review", "status": "failed", "detail": "c2: missing teardown regression test"}
    ]

    only_failed = json.dumps({"verdict": "fail", "failed": ["c2: race on retry", "c3: leaked temp dir"]})
    ok_f, sum_f, fails_f = drive.evaluate_verdict(review_task, only_failed)
    assert ok_f is False and sum_f == "c2: race on retry; c3: leaked temp dir"
    assert [f["detail"] for f in fails_f] == ["c2: race on retry", "c3: leaked temp dir"]

    for bad_failed in ([], [""], None, "not-a-list"):
        body = json.dumps({"verdict": "fail", "reasons": ["c1: p99=9ms verified"], "failed": bad_failed})
        ok_b, sum_b, fails_b = drive.evaluate_verdict(review_task, body)
        assert ok_b is False and sum_b == "review failed without reasons"
        assert fails_b[0]["status"] == "missing_evidence"
        assert "p99=9ms" not in sum_b and all("p99=9ms" not in f["detail"] for f in fails_b)

    ok_p, sum_p, fails_p = drive.evaluate_verdict(
        review_task,
        json.dumps({"verdict": "pass", "reasons": ["c1: p99=9ms verified", "c2: teardown covered"], "failed": []}),
    )
    assert ok_p is True and sum_p == "c1: p99=9ms verified; c2: teardown covered" and fails_p == []

    for bad_pass_failed in (["c2: broken"], [""], None, "none"):
        body = json.dumps({"verdict": "pass", "reasons": ["c1: p99=9ms verified"], "failed": bad_pass_failed})
        ok_c, sum_c, fails_c = drive.evaluate_verdict(review_task, body)
        assert ok_c is False and fails_c[0]["status"] == "missing_evidence"
        assert "pass verdict with failed reasons" in sum_c

    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Mixed review rework",
            "items": [
                {
                    "id": "w",
                    "worker": "builder",
                    "brief": "Build it",
                    "criteria": [{"text": "Fast"}, {"text": "Tested"}],
                }
            ],
        },
    )
    s = story.state.seq
    wid, rev_id = f"task-{s}.w", f"task-{s}.w.review"
    assert '"failed"' in story.state[rev_id].brief and "json:ccu-verdict" in story.state[rev_id].brief
    story("run.ended", live_run(story.state, wid), outcome="ok", result="done")
    story("run.ended", live_run(story.state, rev_id), outcome="ok", result=mixed)
    assert story.state[wid].open and story.state[wid].needs["reworks"] == 1
    assert story.state[wid].needs["failures"] == [
        {"id": "review", "kind": "review", "status": "failed", "detail": "c2: missing teardown regression test"}
    ]


def test_shared_kind_work_revise_and_complete_reviewer_context() -> None:
    story = setup_lane_story()
    long_brief = "Report on engine A. " + ("detail " * 30) + "REQUIRED_TAIL_TOKEN: cite section 4.2."
    shared_v1 = "Shared protocol v1: read every source file in full and quote exact line numbers."
    shared_v2 = "Shared protocol v2: also include latency p99 measurements for each cited path."
    override_text = "Custom override work for item ov."
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Shared-work reports",
            "kinds": {
                "report": {
                    "worker": "research",
                    "work": shared_v1,
                    "criteria": [{"text": "Meets every requirement in item brief and shared work"}],
                }
            },
            "items": [
                {"id": "a", "kind": "report", "brief": long_brief},
                {"id": "ov", "kind": "report", "brief": "Report on override target", "work": override_text},
                {"id": "clr", "kind": "report", "brief": "Report without shared work", "work": None},
                {"id": "down", "kind": "report", "brief": "Synthesize A and override", "after": ["a", "ov"]},
            ],
        },
    )
    s = story.state.seq
    ask_id = f"ask-{s}"
    ta, tov, tclr, tdown = f"task-{s}.a", f"task-{s}.ov", f"task-{s}.clr", f"task-{s}.down"

    pa = run.projection(story.state, ta)
    assert pa["subject"]["brief"] == long_brief and pa["work"] == shared_v1
    assert "shared_work" not in pa["subject"]["needs"]
    assert run.projection(story.state, tov)["work"] == override_text
    assert "work" not in run.projection(story.state, tclr)

    story("titled", ta, title="Engine A report", digest="d1")
    for tid, res in ((ta, "Report A v1"), (tov, "Report OV v1"), (tclr, "Report CLR v1")):
        story("run.ended", live_run(story.state, tid), outcome="ok", result=res)

    ra_rev, rov_rev, rclr_rev = f"{ta}.review", f"{tov}.review", f"{tclr}.review"
    assert story.state[ra_rev].needs["work"] == ta
    ev_a = run.projection(story.state, ra_rev)["evidence"][0]
    assert ev_a["title"] == "Engine A report" and ev_a["brief"] == long_brief and ev_a["work"] == shared_v1
    assert run.projection(story.state, rov_rev)["evidence"][0]["work"] == override_text
    assert "work" not in run.projection(story.state, rclr_rev)["evidence"][0]

    story("run.ended", live_run(story.state, rov_rev), outcome="ok", result=_verdict(True, "c1", "ov ok"))
    story("run.ended", live_run(story.state, ra_rev), outcome="ok", result=_verdict(True, "c1", "a ok"))
    down_ev = {row["id"]: row for row in hosts.dep_evidence(story.state, story.state[tdown])}
    assert "brief" not in down_ev[ta] and "work" not in down_ev[ta]

    assert "(running)" in (refuse_revise(story.state, ask_id, {"kinds": {"report": {"work": shared_v2}}}) or "")
    assert "cannot edit brief" in (refuse_revise(story.state, ask_id, {"items": [{"id": "a", "brief": "New"}]}) or "")

    story("run.ended", live_run(story.state, tdown), outcome="failed", result="interrupted")
    story("drive.revised", ask_id, revise={"kinds": {"report": {"work": shared_v2}}})
    assert story.state[ra_rev].open and not story.state[rov_rev].open and story.state[rov_rev].outcome == "ok"
    ev_a_v2 = run.projection(story.state, ra_rev)["evidence"][0]
    assert ev_a_v2["brief"] == long_brief and ev_a_v2["work"] == shared_v2

    story(
        "run.ended",
        live_run(story.state, ra_rev),
        outcome="ok",
        result=json.dumps({"verdict": "fail", "failed": ["missing p99 latency"]}),
    )
    assert story.state[ta].open and story.state[ta].needs["reworks"] == 1
    pa_v2 = run.projection(story.state, ta)
    assert pa_v2["subject"]["brief"] == long_brief and pa_v2["work"] == shared_v2

    story(
        "drive.revised",
        ask_id,
        revise={"items": [{"id": "ov", "work": None}, {"id": "later", "kind": "report", "brief": "Report later"}]},
    )
    assert story.state[rov_rev].open and "work" not in run.projection(story.state, rov_rev)["evidence"][0]
    assert "work" not in run.projection(story.state, tov)
    assert run.projection(story.state, f"task-{s}.later")["work"] == shared_v2

    research_example = Path(__file__).parent.parent / "cc_unichat/plugin/skills/starting-drives/examples/research.json"
    assert drive.compile_drive(json.loads(research_example.read_text()))["kinds"]["library-report"]["work"]


def test_unstarted_gate_refuses_priority_revise() -> None:
    story = setup_lane_story()
    story(
        "drive.started",
        "lane-a",
        drive={
            "deliverable": "Refuse priority revise on unstarted gate",
            "items": [
                {
                    "id": "work",
                    "worker": "builder",
                    "brief": "Build artifact",
                    "checks": [{"id": "sections", "command": "echo ok"}],
                    "criteria": [{"text": "Artifact matches spec"}],
                },
                {"id": "story", "worker": "builder", "brief": "Write story"},
            ],
        },
    )
    s = story.state.seq
    ask_id = f"ask-{s}"
    work, chk, rev = f"task-{s}.work", f"task-{s}.work.check.sections", f"task-{s}.work.review"
    story_t = f"task-{s}.story"

    story("run.ended", live_run(story.state, work), outcome="ok", result="built")
    for tid in (chk, story_t):
        story("run.ended", live_run(story.state, tid), outcome="unstarted", result="host start failed")
        story("run.ended", live_run(story.state, tid), outcome="unstarted", result="host start failed")

    assert (story.state[work].outcome, story.state[chk].outcome, story.state[rev].outcome) == (
        "ok",
        "unstarted",
        "unstarted",
    )
    assert story.state[story_t].outcome == "unstarted"
    for iid in ("work", "story"):
        err = refuse_revise(story.state, ask_id, {"items": [{"id": iid, "priority": 1}]})
        assert err and f"cannot edit closed item {iid!r} (unstarted)" in err
    err_crit = refuse_revise(story.state, ask_id, {"items": [{"id": "work", "criteria": [{"text": "Shorter spec"}]}]})
    assert err_crit and "cannot edit closed item 'work' (unstarted)" in err_crit


@pytest.mark.anyio
async def test_card_check_ask_requires_passed_item_json_and_blocks_bypasses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.delenv("CCU_RUN", raising=False)

    async def noop(id: str, effect: Effect, state: State) -> Outcome | None:
        return None

    execs = dict.fromkeys("run.start run.stop title judge publish operator.tell".split(), noop)
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: 100.0)
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Aligned card and look checks bind decide --item",
            "kinds": {
                "aligned-card": {
                    "worker": "research",
                    "checks": [{"id": "card", "command": "ccu check decide -"}],
                    "criteria": [{"text": "Card matches evidence"}],
                },
                "look": {
                    "worker": "research",
                    "checks": [{"id": "card", "command": "ccu check decide -"}],
                },
            },
            "items": [
                {"id": "r1", "worker": "research", "brief": "Research only"},
                {"id": "c1", "kind": "aligned-card", "brief": "Draft aligned card"},
                {"id": "c2", "kind": "look", "brief": "Draft look card"},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        ask_id = st["ask"]
        r1, c1, c2 = st["tasks"]["r1"], st["tasks"]["c1"], st["tasks"]["c2"]
        card_v0 = _decision_doc() | {"title": "Round 0 stale card?"}
        card_v1 = _decision_doc() | {"title": "Aligned card v1?"}
        card_v2 = _decision_doc() | {"title": "Look replacement v2?"}
        rewrite = _decision_doc() | {"title": "Caller rewrite?"}

        def wrap(card: dict[str, Any]) -> str:
            page = {"title": card["title"], "blocks": [{"kind": "text", "text": "Evidence"}]}
            return json.dumps({"card": card, "page": page})

        expect_routes = (
            f"ccu decide {ask_id} --item ITEM [--replace DEC]",
            "ccu ask lane-a WORDS then ccu decide NEW_ASK DOC",
        )

        def check_two_line_refusal(msg: str) -> None:
            lines = msg.strip().splitlines()
            assert len(lines) == 2 and expect_routes[0] in lines[0] and expect_routes[1] in lines[1], msg

        # Before any item passes: freehand, lane bypass, and local operator calls are all refused.
        for target, extra in (
            (ask_id, {"run": "run-coord"}),
            (ask_id, {}),
            ("lane-a", {"run": "run-coord"}),
            ("lane-a", {}),
        ):
            reply = daemon.answer(
                {"kind": "decide", "subject": target, "data": {"doc": rewrite, **extra}}, local=not extra
            )
            check_two_line_refusal(reply["refused"])

        # Separate non-card ask on the same lane allows freehand decide.
        sep_ask = daemon.answer({"kind": "lane.asked", "subject": "lane-a", "data": {"text": "Unrelated question"}})[
            "id"
        ]
        sep_res = daemon.answer({"kind": "decide", "subject": sep_ask, "data": {"doc": rewrite}})
        assert "refused" not in sep_res and daemon.state[f"dec-{sep_res['seq']}"].doc == rewrite

        # Non-card item (even after passing with wrapped card JSON) and unpassed card item are both refused.
        daemon.submit("run.ended", live_run(daemon.state, r1), {"outcome": "ok", "result": wrap(card_v1)})
        assert (
            "not a card-producing item"
            in daemon.answer({"kind": "decide", "subject": ask_id, "data": {"item": "r1"}})["refused"]
        )
        assert (
            "has not passed" in daemon.answer({"kind": "decide", "subject": ask_id, "data": {"item": "c1"}})["refused"]
        )

        # c1 fails round 0 check, reworks round 1, stays blocked until review also passes.
        daemon.submit("run.ended", live_run(daemon.state, c1), {"outcome": "ok", "result": wrap(card_v0)})
        daemon.submit("run.ended", live_run(daemon.state, f"{c1}.check.card"), {"outcome": "failed", "result": "bad"})
        daemon.submit("run.ended", live_run(daemon.state, c1), {"outcome": "ok", "result": wrap(card_v1)})
        daemon.submit("run.ended", live_run(daemon.state, f"{c1}.check.card"), {"outcome": "ok", "result": "ok"})
        assert (
            "has not passed" in daemon.answer({"kind": "decide", "subject": ask_id, "data": {"item": "c1"}})["refused"]
        )
        daemon.submit("run.ended", live_run(daemon.state, f"{c1}.review"), {"outcome": "ok", "result": _verdict(True)})

        # c2 (kind look, check-only) passes with wrapped card_v2.
        daemon.submit("run.ended", live_run(daemon.state, c2), {"outcome": "ok", "result": wrap(card_v2)})
        daemon.submit("run.ended", live_run(daemon.state, f"{c2}.check.card"), {"outcome": "ok", "result": "ok"})

        async with await daemon.listen(tmp_path / "ccu.sock"):
            runner = CliRunner()
            # CLI rejects neither or both DOC and --item.
            assert runner.invoke(cli.main, ["decide", ask_id]).exit_code == 2
            assert runner.invoke(cli.main, ["decide", ask_id, json.dumps(rewrite), "--item", "c1"]).exit_code == 2

            # CLI posts c1's exact passed round-1 JSON card directly.
            posted = await asyncio.to_thread(runner.invoke, cli.main, ["decide", ask_id, "--item", "c1"])
            assert posted.exit_code == 0, posted.output
            dec_id = json.loads(posted.output)["decision"]
            assert daemon.state[dec_id].doc == card_v1

            # Freehand replace rewrite is refused even after pass; --item --replace updates in place with c2's JSON.
            bad_rep = await asyncio.to_thread(
                runner.invoke, cli.main, ["decide", ask_id, json.dumps(rewrite), "--replace", dec_id]
            )
            assert bad_rep.exit_code != 0
            check_two_line_refusal(bad_rep.output.removeprefix("Error: "))

            replaced = await asyncio.to_thread(
                runner.invoke, cli.main, ["decide", ask_id, "--item", "c2", "--replace", dec_id]
            )
            assert replaced.exit_code == 0, replaced.output
            assert json.loads(replaced.output)["decision"] == dec_id and daemon.state[dec_id].doc == card_v2
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_boat_start_window_hold_waits_until_frees_at_and_recovers_jobs_and_reviews(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1797462000.0]
    frees_at, frees_at2 = 1797465600.0, 1797469200.0
    frees_iso, frees_iso2 = "2026-12-17T00:00:00Z", "2026-12-17T01:00:00Z"
    quota_err = (
        "cc-remote: boat api HTTP 429 (start_window_exhausted): day start window exhausted "
        "(limit 924, cause plan, freesAt {frees}); the provider returned no machine ID for ccu-1"
    )
    (tmp_path / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "REPOS", {})
    monkeypatch.setitem(hosts.PROFILES["role"], "review", {**hosts.PROFILES["role"]["review"], "host": "remote"})
    monkeypatch.setattr(run, "detach", lambda *_, **__: 42)
    monkeypatch.setattr(run, "keyed", lambda *_, **__: asyncio.sleep(0))
    monkeypatch.setattr(run, "refresh_remote_config", lambda *_, **__: asyncio.sleep(0))
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))
    claims: list[str] = []
    hold_until, hold_iso = [frees_at], [frees_iso]

    async def fake_spawned(*argv: str, **_: Any) -> tuple[int, str]:
        if argv[:3] == ("cc-remote", "pool", "claim"):
            claims.append(argv[3])
            if now[0] < hold_until[0]:
                return 1, quota_err.format(frees=hold_iso[0])
            return 0, json.dumps({"workspace": f"ws-{len(claims)}", "machine": f"bx_{len(claims)}"})
        return 0, ""

    monkeypatch.setattr(run, "spawned", fake_spawned)
    started_other: list[tuple[str, str]] = []

    async def start_exec(effect_id: str, effect: Effect, state: State) -> Outcome:
        task = state.subjects.get(effect.data["about"])
        if isinstance(task, Task) and hosts.boxed(task):
            return await run.start(effect_id, effect, state)
        started_other.append((effect.data["role"], effect.data["about"]))
        host = "cursor:bc-1" if effect.data["role"] == "implement" else "local"
        started = {"stream": str(tmp_path / f"{effect_id}.jsonl"), "pid": None, "host": host}
        return "run.started", effect.data["run"], started

    async def noop(*_: Any) -> Outcome:
        return None

    async def settle_running(d: Daemon) -> None:
        while d.running:
            await asyncio.gather(*list(d.running))

    execs = {"run.start": start_exec, "run.follow": noop, "host.release": noop, "judge": noop, "title": noop}
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: now[0])
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Recover box jobs and remote reviews after Boat start quota frees",
            "items": [
                {
                    "id": "w1",
                    "worker": "research",
                    "brief": "Produce report for box check and remote review",
                    "checks": [{"id": "boxchk", "command": "pytest -q"}],
                    "criteria": [{"text": "Box check passes", "check": "boxchk"}, {"text": "Remote review passes"}],
                },
                {"id": "jbox", "worker": "job", "command": "echo box", "brief": "Run standalone box job"},
                {"id": "jloc", "worker": "job", "host": "local", "command": "echo local", "brief": "Run local job"},
                {"id": "impl", "worker": "implement", "repo": "yasyf/cc-unichat", "brief": "Run Cursor implement"},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        ask_id = st["ask"]
        w1, jbox, jloc, impl = (st["tasks"][k] for k in ("w1", "jbox", "jloc", "impl"))
        chk, rev = f"{w1}.check.boxchk", f"{w1}.review"
        await settle_running(daemon)

        # First box job hits Boat 429, sets named hold-box until freesAt, does not retry, keeps local/Cursor eligible.
        hold = daemon.state[hosts.HOLD_BOX]
        assert isinstance(hold, Hold) and hold.open and hold.wait.deadline == frees_at
        assert "day" in hold.why and "limit 924" in hold.why
        assert len(claims) == 1
        assert daemon.state[jbox].open and daemon.state[jbox].wait == until(hosts.HOLD_BOX)
        jbox_runs = [r for r in daemon.state.of(Run) if r.about == jbox]
        assert [r.outcome for r in jbox_runs] == ["held"]
        assert {about for _, about in started_other} >= {w1, jloc, impl}
        assert not daemon.state.defects and not dangling(daemon.state) and not stalled(daemon.state)

        # Completing w1 queues box check onto hold-box with zero claim attempts; passing RUN_LEASE causes no lease loss.
        daemon.submit("run.ended", live_run(daemon.state, w1), {"outcome": "ok", "result": "report ready"})
        await settle_running(daemon)
        assert len(claims) == 1 and daemon.state[chk].open and daemon.state[chk].wait == until(hosts.HOLD_BOX)
        now[0] += 900.0
        daemon.drain()
        await settle_running(daemon)
        assert len(claims) == 1 and not daemon.state.defects and daemon.state[w1].needs.get("reworks", 0) == 0

        # Named wait, limit, and freesAt surface on task_info, spend.live, projection, and ask_summaries.
        t_st, t_why, _, t_att = pages.task_info(daemon.state, daemon.state[jbox], jbox_runs, at=now[0])
        assert t_st == "held" and t_why and "limit 924" in t_why and "frees" in t_why and not t_att
        live_text = spend.live(daemon.state, now[0])
        assert hosts.HOLD_BOX in live_text and "limit 924" in live_text and "frees" in live_text
        proj = run.projection(daemon.state, "lane-a")
        assert proj["holds"] and proj["holds"][0]["id"] == hosts.HOLD_BOX and "limit 924" in proj["holds"][0]["why"]
        daemon.submit("run.ended", live_run(daemon.state, jloc), {"outcome": "ok", "result": "local ok"})
        daemon.submit("run.ended", live_run(daemon.state, impl), {"outcome": "ok", "result": "cursor ok"})
        await settle_running(daemon)
        while owner_run := daemon.state["lane-a"].run:
            daemon.submit("run.ended", owner_run, {"outcome": "ok", "result": "noted"})
            await settle_running(daemon)
        summaries = pages.ask_summaries(daemon.state, pages.runs_by(daemon.state), now[0])
        ask_st, ask_why = pages.ask_status(daemon.state[ask_id], summaries)
        assert ask_st == "held" and ask_why and "limit 924" in ask_why and "frees" in ask_why

        # At freesAt, hold-box fires and both box jobs start automatically without rework or defects.
        now[0] = frees_at
        daemon.drain()
        await settle_running(daemon)
        assert not daemon.state[hosts.HOLD_BOX].open and len(claims) == 3
        daemon.submit("run.ended", live_run(daemon.state, jbox), {"outcome": "ok", "result": "box ok"})
        hold_until[0], hold_iso[0] = frees_at2, frees_iso2
        daemon.submit("run.ended", live_run(daemon.state, chk), {"outcome": "ok", "result": "check ok"})
        await settle_running(daemon)

        # Remote review hitting Boat 429 also holds until freesAt2 with zero rework, then recovers automatically.
        hold2 = daemon.state[hosts.HOLD_BOX]
        assert hold2.open and hold2.wait.deadline == frees_at2 and len(claims) == 4
        assert daemon.state[rev].open and daemon.state[rev].wait == until(hosts.HOLD_BOX)
        assert daemon.state[w1].needs.get("reworks", 0) == 0 and not daemon.state.defects
        assert not dangling(daemon.state) and not stalled(daemon.state)

        now[0] = frees_at2
        daemon.drain()
        await settle_running(daemon)
        assert not daemon.state[hosts.HOLD_BOX].open and len(claims) == 5
        daemon.submit("run.ended", live_run(daemon.state, rev), {"outcome": "ok", "result": _verdict(True)})
        await settle_running(daemon)
        done = (w1, chk, rev, jbox, jloc, impl)
        assert all(not daemon.state[tid].open and daemon.state[tid].outcome == "ok" for tid in done)
        assert daemon.state[w1].needs.get("reworks", 0) == 0 and not daemon.state.defects
        assert not dangling(daemon.state) and not stalled(daemon.state)
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()


async def test_remote_workspace_header_replays_across_hold_box_restart_without_reclaiming(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1797462000.0]
    frees_at, frees_iso = 1797465600.0, "2026-12-17T00:00:00Z"
    quota_err = (
        "cc-remote: boat api HTTP 429 (start_window_exhausted): day start window exhausted "
        f"(limit 924, cause plan, freesAt {frees_iso}); the provider returned no machine ID for ccu-1"
    )
    (tmp_path / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "REPOS", {})
    monkeypatch.setattr(run, "refresh_remote_config", lambda *_, **__: asyncio.sleep(0))

    claims: list[str] = []
    keyed_entered, keyed_release = asyncio.Event(), asyncio.Event()

    async def fake_spawned(*argv: str, **_: Any) -> tuple[int, str]:
        if argv[:3] == ("cc-remote", "pool", "claim"):
            claims.append(argv[3])
            if len(claims) == 1:
                return 0, json.dumps({"workspace": "ws-1", "machine": "bx_1"})
            if now[0] < frees_at:
                return 1, quota_err
            return 0, json.dumps({"workspace": f"ws-{len(claims)}", "machine": f"bx_{len(claims)}"})
        return 0, ""

    async def fake_keyed(*_: Any, **__: Any) -> None:
        keyed_entered.set()
        await keyed_release.wait()

    def fake_detach(_argv: list[str], _stream: Path, _stdin: bytes, gate: Path, *_: Any) -> int:
        gate.write_text("42\n")
        return 42

    async def noop(*_: Any) -> Outcome:
        return None

    async def settle_running(d: Daemon) -> None:
        while d.running:
            await asyncio.gather(*list(d.running))

    monkeypatch.setattr(run, "spawned", fake_spawned)
    monkeypatch.setattr(run, "keyed", fake_keyed)
    monkeypatch.setattr(run, "detach", fake_detach)

    execs = {"run.start": run.start, "run.follow": noop, "host.release": noop, "judge": noop, "title": noop}
    db = tmp_path / "log.db"
    daemon = Daemon(Log(db), execs, now=lambda: now[0])
    try:
        daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
        daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
        defn = {
            "deliverable": "Replay recorded remote workspace header across hold-box restart",
            "items": [
                {"id": "j1", "worker": "job", "command": "echo 1", "brief": "First box job"},
                {"id": "j2", "worker": "job", "command": "echo 2", "brief": "Second box job hits 429"},
                {"id": "j3", "worker": "job", "command": "echo 3", "brief": "Third box job needs new claim"},
            ],
        }
        st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
        j1, j2, j3 = (st["tasks"][k] for k in ("j1", "j2", "j3"))
        await keyed_entered.wait()
        id1, eff1 = next(
            (i, e)
            for i, e in daemon.log.pending()
            if e.kind == "run.start" and (tmp_path / "runs" / f"{i}.jsonl").is_file()
        )
        run1 = eff1.data["run"]
        other_box = j2 if eff1.data["about"] == j1 else j1
        while other := [t for t in daemon.running if t.get_name() != id1]:
            await asyncio.gather(*other)

        header_path = tmp_path / "runs" / f"{id1}.jsonl"
        assert run.header(header_path)[0]["workspace"] == "ws-1"
        assert not header_path.with_suffix(".pid").exists()
        assert isinstance(daemon.state[hosts.HOLD_BOX], Hold) and daemon.state[hosts.HOLD_BOX].open
        assert len(claims) == 2
        run3 = live_run(daemon.state, j3)
        assert daemon.state[run3].held is not None and daemon.state[run3].wait == until(hosts.HOLD_BOX)
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()

    keyed_release.set()
    restarted = Daemon(Log(db), execs, now=lambda: now[0])
    try:
        assert any(i == id1 for i, _ in restarted.log.pending())
        restarted.started()
        restarted.resume()
        await settle_running(restarted)

        assert restarted.state[hosts.HOLD_BOX].open
        r1 = restarted.state[run1]
        assert r1.open and r1.held is None and r1.stream == str(header_path)
        assert r1.workspace == "ws-1" and r1.host == "bx_1" and header_path.with_suffix(".pid").exists()
        assert len(claims) == 2
        assert restarted.state[run3].held is not None and restarted.state[run3].wait == until(hosts.HOLD_BOX)

        now[0] = frees_at
        restarted.drain()
        await settle_running(restarted)
        assert not restarted.state[hosts.HOLD_BOX].open
        assert len(claims) == 4
        assert restarted.state[run1].workspace == "ws-1" and restarted.state[run1].stream == str(header_path)
        later = {restarted.state[live_run(restarted.state, other_box)].workspace, restarted.state[run3].workspace}
        assert later == {"ws-3", "ws-4"}
        assert not restarted.state.defects and not dangling(restarted.state) and not stalled(restarted.state)
    finally:
        for t in list(restarted.running):
            t.cancel()
        if restarted.running:
            await asyncio.gather(*restarted.running, return_exceptions=True)
        if restarted.timer is not None:
            restarted.timer.cancel()
        restarted.log.db.close()


async def test_provider_quota_hold_surfaces_in_spend_and_show_and_wakes_on_verified_demand(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = [1797462000.0]
    stale_iso = "2026-12-16T23:00:00Z"
    frees_at, frees_iso = 1797465600.0, "2026-12-17T00:00:00Z"
    frees_at2, frees_iso2 = 1797469200.0, "2026-12-17T01:00:00Z"
    missing_err = (
        "cc-remote: boat api HTTP 429 (start_window_exhausted): day start window exhausted "
        "(limit 924, cause plan); the provider returned no machine ID for ccu-1"
    )
    stale_err = (
        "cc-remote: boat api HTTP 429 (start_window_exhausted): minute start window exhausted "
        f"(limit 12, cause plan, freesAt {stale_iso}); the provider returned no machine ID for ccu-2"
    )
    known_err = (
        "cc-remote: boat api HTTP 429 (start_window_exhausted): day start window exhausted "
        f"(limit 924, cause plan, freesAt {frees_iso2}); the provider returned no machine ID for ccu-3"
    )
    for bad in (
        "{}",
        json.dumps({"ok": True, "canStart": True}),
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": None}),
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": "0"}),
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": False}),
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": -0.05}),
        json.dumps({"ok": True, "canStart": False, "nextStartDollars": 0}),
        json.dumps({"ok": False, "canStart": True, "nextStartDollars": 0}),
        {"ok": True, "canStart": True, "nextStartDollars": float("nan")},
        {"ok": True, "canStart": True, "nextStartDollars": float("inf")},
    ):
        assert not run.usable_capacity(bad), bad
    for good in (
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": 0}),
        json.dumps({"canStart": True, "nextStartDollars": 0.0}),
        json.dumps({"ok": True, "canStart": True, "nextStartDollars": 0.05}),
    ):
        assert run.usable_capacity(good), good

    (tmp_path / "config.toml").write_text('[remote]\ncommand = ["cc-remote"]\n')
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.delenv("CCU_URL", raising=False)
    monkeypatch.setattr(run, "HOME", tmp_path)
    monkeypatch.setattr(run, "REPOS", {})
    monkeypatch.setattr(run, "HOLD_CHECK_TIMEOUT", 0.02)
    monkeypatch.setitem(hosts.PROFILES["role"], "review", {**hosts.PROFILES["role"]["review"], "host": "remote"})
    monkeypatch.setattr(run, "detach", lambda *_, **__: 42)
    monkeypatch.setattr(run, "keyed", lambda *_, **__: asyncio.sleep(0))
    monkeypatch.setattr(run, "refresh_remote_config", lambda *_, **__: asyncio.sleep(0))
    monkeypatch.setattr(run, "identities", lambda: ("true", {}))

    claims, checks = [], []
    claim_err: list[str | None] = [missing_err]
    replies: list[Any] = [
        (0, json.dumps({"ok": True, "canStart": True, "nextStartDollars": None})),
        (1, "boat: unavailable"),
        "timeout",
        (
            0,
            json.dumps(
                {
                    "ok": True,
                    "canStart": False,
                    "nextStartDollars": None,
                    "startWindowFull": {"window": "minute", "limit": 12, "freesAt": stale_iso},
                }
            ),
        ),
        (
            0,
            json.dumps(
                {
                    "ok": True,
                    "canStart": False,
                    "nextStartDollars": None,
                    "startWindowFull": {"window": "day", "limit": 924, "freesAt": frees_iso},
                }
            ),
        ),
        (0, json.dumps({"ok": True, "canStart": True, "nextStartDollars": 0.05})),
        (0, json.dumps({"ok": True, "canStart": False, "nextStartDollars": None})),
        (0, json.dumps({"ok": True, "canStart": True, "nextStartDollars": 0})),
    ]

    async def fake_spawned(*argv: str, **_: Any) -> tuple[int, str]:
        if argv[:3] == ("cc-remote", "pool", "claim"):
            claims.append(argv[3])
            if claim_err[0] is not None:
                return 1, claim_err[0]
            return 0, json.dumps({"workspace": f"ws-{len(claims)}", "machine": f"bx_{len(claims)}"})
        if argv == ("boat", "limits", "--json", "--no-update"):
            checks.append(now[0])
            reply = replies.pop(0)
            if reply == "timeout":
                await asyncio.get_running_loop().create_future()
            return reply
        return 0, ""

    monkeypatch.setattr(run, "spawned", fake_spawned)

    async def start_exec(effect_id: str, effect: Effect, state: State) -> Outcome:
        task = state.subjects.get(effect.data["about"])
        if isinstance(task, Task) and hosts.boxed(task):
            return await run.start(effect_id, effect, state)
        started = {"stream": str(tmp_path / f"{effect_id}.jsonl"), "pid": None, "host": "local"}
        return "run.started", effect.data["run"], started

    async def noop(*_: Any) -> Outcome:
        return None

    async def released(_id: str, effect: Effect, _state: State) -> Outcome:
        return "host.released", effect.data["release"], {}

    async def settle_running(d: Daemon) -> None:
        while d.running:
            await asyncio.gather(*list(d.running))

    async def ccu(*args: str) -> str:
        res = await asyncio.to_thread(CliRunner().invoke, cli.main, list(args))
        assert res.exit_code == 0, res.output
        return res.output

    execs = {
        "run.start": start_exec,
        "run.follow": noop,
        "host.release": released,
        "hold.check": run.hold_check,
        "judge": noop,
        "title": noop,
    }
    daemon = Daemon(Log(tmp_path / "log.db"), execs, now=lambda: now[0])
    try:
        async with await daemon.listen(tmp_path / "ccu.sock"):
            daemon.submit("budget.configured", spend.BUDGET, spend.DEFAULT | {"caps": 10, "job_caps": 10})
            daemon.submit("lane.configured", "lane-a", {"channel": "C1"})
            defn = {
                "deliverable": "Surface provider quota holds and wake on verified demand",
                "items": [
                    {"id": "w1", "worker": "research", "brief": "Work 1", "criteria": [{"text": "Review 1"}]},
                    {
                        "id": "w2",
                        "worker": "research",
                        "brief": "Work 2",
                        "criteria": [{"text": "Review 2"}],
                        "after": ["w1"],
                    },
                ],
            }
            st = daemon.answer({"kind": "drive.started", "subject": "lane-a", "data": {"drive": defn}})
            ask_id, w1, w2 = st["ask"], st["tasks"]["w1"], st["tasks"]["w2"]
            r1, r2 = f"{w1}.review", f"{w2}.review"
            await settle_running(daemon)

            # Idle: zero boat limits checks, plain spend omits holds/held, show --json empty.
            now[0] += 120.0
            daemon.drain()
            await settle_running(daemon)
            assert checks == []
            plain_idle = await ccu("spend")
            assert "Holds (" not in plain_idle and "Held (" not in plain_idle
            show_idle = json.loads(await ccu("show", "--json"))
            assert show_idle["held"] == [] and "holds" not in show_idle

            # Missing freesAt suspends r1, checks once, displays reason + frees unknown (never scheduling deadline).
            daemon.submit("run.ended", live_run(daemon.state, w1), {"outcome": "ok", "result": "w1 done"})
            await settle_running(daemon)
            hold = daemon.state[hosts.HOLD_BOX]
            assert isinstance(hold, Hold) and hold.open and hold.check == hold.wait.deadline
            assert len(claims) == 1 and len(checks) == 1
            assert daemon.state[r1].open and daemon.state[r1].wait == until(hosts.HOLD_BOX)
            assert [r.outcome for r in daemon.state.of(Run) if r.about == r1] == ["held"]
            sched_clock = spend.clock(daemon.state, hold.wait.deadline)
            want_unknown = {
                "id": hosts.HOLD_BOX,
                "why": "Box start limit (day, limit 924)",
                "until": None,
                "frees": "unknown",
            }
            plain_u = await ccu("spend")
            assert f"Holds (1):\n  {hosts.HOLD_BOX}  Box start limit (day, limit 924), frees unknown" in plain_u
            assert f"Held (1): {r1}" in plain_u and sched_clock not in plain_u
            show_u = json.loads(await ccu("show", "--json"))
            assert show_u["held"] == [r1] and show_u["holds"] == [want_unknown]
            assert json.loads(await ccu("show", r1))["hold"] == want_unknown
            assert f"{hosts.HOLD_BOX}  Box start limit (day, limit 924), frees unknown" in spend.live(
                daemon.state, now[0]
            )
            assert run.projection(daemon.state, "lane-a")["holds"] == [want_unknown]
            t_st, t_why, _, _ = pages.task_info(daemon.state, daemon.state[r1], [], at=now[0])
            assert t_st == "held" and t_why == "Box start limit (day, limit 924), frees unknown"
            assert not daemon.state.defects and not dangling(daemon.state) and not stalled(daemon.state)

            # Failed, timed-out, and stale-freesAt rechecks keep the unknown hold without releasing or retrying starts.
            for expected in (2, 3, 4):
                now[0] += 60.0
                daemon.drain()
                await settle_running(daemon)
                h = daemon.state[hosts.HOLD_BOX]
                assert len(claims) == 1 and len(checks) == expected and h.open and h.check == h.wait.deadline
                assert not daemon.state.defects

            # Refresh with future provider freesAt upgrades hold to known freesAt and displays it everywhere.
            now[0] += 60.0
            daemon.drain()
            await settle_running(daemon)
            hold_k = daemon.state[hosts.HOLD_BOX]
            assert hold_k.open and hold_k.wait.deadline == frees_at and hold_k.check == now[0] + 60.0
            want_known = {
                "id": hosts.HOLD_BOX,
                "why": "Box start limit (day, limit 924)",
                "until": frees_at,
                "frees": spend.clock(daemon.state, frees_at),
            }
            plain_k = await ccu("spend")
            assert f"  {hosts.HOLD_BOX}  Box start limit (day, limit 924), frees {want_known['frees']}" in plain_k
            assert f"Held (1): {r1}" in plain_k
            assert json.loads(await ccu("show", "--json"))["holds"] == [want_known]
            assert json.loads(await ccu("show", r1))["hold"] == want_known

            # Verified paid capacity wakes r1 early before freesAt without rework.
            claim_err[0] = None
            now[0] += 60.0
            assert now[0] < frees_at
            daemon.drain()
            await settle_running(daemon)
            assert len(checks) == 6 and not daemon.state[hosts.HOLD_BOX].open and len(claims) == 2
            daemon.submit("run.ended", live_run(daemon.state, r1), {"outcome": "ok", "result": _verdict(True)})
            await settle_running(daemon)
            assert not daemon.state[r1].open and daemon.state[r1].outcome == "ok"
            plain_done = await ccu("spend")
            assert "Holds (" not in plain_done and "Held (" not in plain_done
            show_done = json.loads(await ccu("show", "--json"))
            assert show_done["held"] == [] and "holds" not in show_done
            assert "hold" not in json.loads(await ccu("show", r1))

            # Idle after release performs zero boat limits checks.
            now[0] += 180.0
            daemon.drain()
            await settle_running(daemon)
            assert len(checks) == 6

            # Stale freesAt on w2.review suspends as unknown, then wakes on included capacity (nextStartDollars=0).
            claim_err[0] = stale_err
            daemon.submit("run.ended", live_run(daemon.state, w2), {"outcome": "ok", "result": "w2 done"})
            await settle_running(daemon)
            assert (
                daemon.state[hosts.HOLD_BOX].open
                and daemon.state[hosts.HOLD_BOX].check == daemon.state[hosts.HOLD_BOX].wait.deadline
            )
            assert json.loads(await ccu("show", "--json"))["holds"][0]["frees"] == "unknown"
            assert len(claims) == 3 and len(checks) == 7

            claim_err[0] = None
            now[0] += 60.0
            daemon.drain()
            await settle_running(daemon)
            assert not daemon.state[hosts.HOLD_BOX].open and len(claims) == 4 and len(checks) == 8
            daemon.submit("run.ended", live_run(daemon.state, r2), {"outcome": "ok", "result": _verdict(True)})
            await settle_running(daemon)

            # Demand only: stopping the sole held box job suppresses boat limits checks until timed close.
            claim_err[0] = known_err
            daemon.answer(
                {
                    "kind": "task",
                    "subject": ask_id,
                    "data": {"role": "job", "brief": "stop me", "needs": {"command": "echo x"}},
                }
            )
            j_stop = f"task-{daemon.state.seq}"
            await settle_running(daemon)
            assert daemon.state[hosts.HOLD_BOX].open and daemon.state.hold_waiters == frozenset({j_stop})
            daemon.submit("task.stopped", j_stop, {"why": "cancelled"})
            assert daemon.state.hold_waiters == frozenset()
            now[0] += 60.0
            daemon.drain()
            await settle_running(daemon)
            assert len(checks) == 8
            now[0] = frees_at2
            daemon.drain()
            await settle_running(daemon)
            assert not daemon.state[hosts.HOLD_BOX].open and len(checks) == 8
            assert all(not daemon.state[tid].open and daemon.state[tid].outcome == "ok" for tid in (w1, r1, w2, r2))
            assert not daemon.state.defects and not dangling(daemon.state) and not stalled(daemon.state)
    finally:
        for t in list(daemon.running):
            t.cancel()
        if daemon.running:
            await asyncio.gather(*daemon.running, return_exceptions=True)
        if daemon.timer is not None:
            daemon.timer.cancel()
        daemon.log.db.close()


def test_show_json_and_spend_read_visits_stay_bounded_at_1_and_25000_idle_and_held() -> None:
    class CountedSubjects(Mapping[str, Subject]):
        def __init__(self, data: Mapping[str, Subject]) -> None:
            self._data = data
            self.steps = 0
            self.gets = 0

        def __getitem__(self, key: str) -> Subject:
            self.gets += 1
            return self._data[key]

        def __contains__(self, key: object) -> bool:
            return key in self._data

        def __len__(self) -> int:
            return len(self._data)

        def __iter__(self) -> Iterator[str]:
            for key in self._data:
                self.steps += 1
                yield key

    now = 1797462000.0
    plan = spend.Budget(
        id=spend.BUDGET,
        wait=Wait(deadline=now + 3600.0),
        ceilings={str(k): float(v) for k, v in spend.DEFAULT["ceilings"].items()},
        meta=spend.DEFAULT["meta"],
        zone=spend.DEFAULT["zone"],
    )
    lane = Lane(id="lane-a", wait=OWNER, channel="C1")
    ask = Ask(id="ask-1", wait=OWNER, words="run box work", source="ask-1", lane="lane-a")

    for n in (1, 25_000):
        filler = [
            Task(id=f"task-bg-{i}", wait=None, ask="ask-1", lane="lane-a", brief="done", role="job", outcome="ok")
            for i in range(1, n + 1)
        ]
        idle_base = State().put(plan, lane, ask, *filler)
        idle_counts = CountedSubjects(idle_base.subjects)
        idle = replace(idle_base, subjects=idle_counts)

        # Direct hold lookup on idle makes zero scans and one key lookup.
        assert spend.open_holds(idle) == [] and idle_counts.steps == 0 and idle_counts.gets == 1

        idle_counts.steps = idle_counts.gets = 0
        idle_hosts = spend.hosts(idle, now)
        assert idle_hosts["held"] == [] and "holds" not in idle_hosts
        assert idle_counts.steps == len(idle.subjects)

        idle_counts.steps = idle_counts.gets = 0
        idle_summary = spend.summary(idle, now)
        assert idle_summary["held"] == [] and "holds" not in idle_summary
        idle_spend_scans = idle_counts.steps // len(idle.subjects)
        assert idle_counts.steps % len(idle.subjects) == 0

        # Transitioning subjects updates the waiter index incrementally without rescanning on read.
        hold = Hold(
            id=hosts.HOLD_BOX, wait=Wait(deadline=now + 60.0), why="Box start limit (day, limit 924)", check=now + 60.0
        )
        t1 = Task(id="task-held-1", wait=until(hosts.HOLD_BOX), ask="ask-1", lane="lane-a", brief="box 1", role="job")
        t2 = Task(id="task-held-2", wait=until("run-held-2"), ask="ask-1", lane="lane-a", brief="box 2", role="job")
        r2 = Run(id="run-held-2", wait=until(hosts.HOLD_BOX), role="job", about="task-held-2", lane="lane-a", held={})
        held_base = idle_base.put(hold, t1, t2, r2)
        assert held_base.hold_waiters == frozenset({"run-held-2", "task-held-1"})
        held_counts = CountedSubjects(held_base.subjects)
        held = replace(held_base, subjects=held_counts)

        want = {"id": hosts.HOLD_BOX, "why": hold.why, "until": None, "frees": "unknown"}
        assert spend.open_holds(held) == [want] and held_counts.steps == 0 and held_counts.gets <= 2

        held_counts.steps = held_counts.gets = 0
        assert spend.task_hold(held, t1) == want and spend.task_hold(held, t2) == want
        assert held_counts.steps == 0 and held_counts.gets <= 6

        held_counts.steps = held_counts.gets = 0
        held_hosts = spend.hosts(held, now)
        assert held_hosts["held"] == ["run-held-2", "task-held-1"] and held_hosts["holds"] == [want]
        assert held_counts.steps == len(held.subjects)

        held_counts.steps = held_counts.gets = 0
        held_summary = spend.summary(held, now)
        assert held_summary["held"] == ["run-held-2", "task-held-1"] and held_summary["holds"] == [want]
        assert held_counts.steps // len(held.subjects) == idle_spend_scans
        assert held_counts.steps % len(held.subjects) == 0
        plain = spend.brief(held_summary)
        assert f"Holds (1):\n  {hosts.HOLD_BOX}  {hold.why}, frees unknown" in plain
        assert "Held (2): run-held-2, task-held-1" in plain

        cleared = held_base.put(replace(t1, wait=OWNER), replace(r2, wait=None, held=None, outcome="ok"))
        assert cleared.hold_waiters == frozenset()
