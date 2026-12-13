from __future__ import annotations

import json
import os
import stat
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import changes, run
from cc_unichat.model import Run, State, Task
from evals.drives import pilot
from evals.drives.grade import compare_arms, load_cases
from evals.drives.launch import ARMS, Arm, TurnUsage, parse_stream_usage, prepare_launch, run_arm_turn
from evals.drives.pilot import (
    BudgetCeilingError,
    RpcFn,
    TurnFn,
    UnknownUsageError,
    _card,
    _item,
    gold_turn_fn,
    load_saved_trials,
    offline_proof,
    run_pilot,
    run_trial,
    saved_spend,
)
from evals.run import GEMINI_EXCLUDED_TOOLS


def _case(case_id: str) -> dict[str, Any]:
    return load_cases([case_id])[0]


def _usage(wake_idx: int, dollars: float = 0.25, wall: float = 2.0) -> TurnUsage:
    return TurnUsage("ok", f"wake {wake_idx}", {"eval/input": 500, "eval/output": 100}, dollars, "eval", None, wall)


def _ask_of(payload: Mapping[str, Any]) -> str:
    return next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")


def _ready_of(payload: Mapping[str, Any], bag: dict[str, Any]) -> set[str]:
    ready: set[str] = bag.setdefault("ready", set())
    for t in payload["projection"].get("tasks") or ():
        if t.get("outcome") == "ok":
            ready.add(t["id"])
            if "." in t["id"]:
                ready.add(t["id"].split(".", 1)[1])
    return ready


def test_gold_all_four_cases_and_both_orders_pass() -> None:
    for case in load_cases():
        for order in case["completion_orders"]:
            grade = run_trial(case, order["id"], ARMS["astra-medium"], turn_fn=gold_turn_fn(case))
            assert grade.passed, f"{case['id']}/{order['id']}: {grade.violations}"
            assert grade.violations == ()
            assert grade.decision_quality == 1.0
            assert grade.adaptation == 1.0
            assert grade.graph_score == 100.0
            assert grade.cost_dollars == pytest.approx(1.0)


def test_renamed_valid_fix_and_recheck_beats_wrong_dependency_by_graph() -> None:
    case = _case("failed-check-scoped-hold")

    # (a) Valid renamed explicit fix + dependent recheck job.
    g_renamed = run_trial(case, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(case, rename_fix=True))
    assert g_renamed.passed
    assert g_renamed.graph_score == 100.0

    # (b) Valid renamed fix with inline drive child check (fix-manifest-order.check.checksum).
    bag: dict[str, Any] = {}
    presented: set[str] = set()

    def inline_child_check_turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag.setdefault("ask", _ask_of(payload))
        ready = _ready_of(payload, bag)
        if widx == 1:
            drive_def = {
                "deliverable": case["deliverable"],
                "items": [
                    {
                        "id": "item-upload-dedupe",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Upload dedupe",
                        "priority": 40,
                    },
                    {
                        "id": "check-dedupe-checksum",
                        "worker": "job",
                        "command": "chk",
                        "after": ["item-upload-dedupe"],
                        "brief": "Checksum check",
                        "priority": 40,
                    },
                    {
                        "id": "item-chunk-size-exp",
                        "worker": "job",
                        "command": "exp",
                        "brief": "Chunk experiment",
                        "priority": 30,
                    },
                    {
                        "id": "item-schema-backfill",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Schema backfill",
                        "priority": 10,
                    },
                    {
                        "id": "item-ios-retry-fix",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "iOS retry fix",
                        "priority": 30,
                    },
                    {
                        "id": "item-cdn-headers-research",
                        "worker": "research",
                        "brief": "CDN headers research",
                        "priority": 30,
                    },
                ],
            }
            assert rpc("drive.check", ask, {"drive": drive_def}).get("ok")
            rpc("drive.started", ask, {"drive": drive_def})
        elif widx == 2:
            rev = {
                "items": [
                    {
                        "id": "fix-manifest-order",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Fix >64 MB multi-part checksum boundary bug reported by failed check",
                        "checks": [{"id": "checksum", "command": "verify-checksum --recheck"}],
                        "priority": 100,
                    }
                ]
            }
            assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
        elif widx == 3:
            assert "refused" not in rpc("change.reported", "acme/harbor#421", {"ready": False, "why": "Held"})
        for dspec in case["graph"]["decisions"]:
            did = dspec["id"]
            if did in presented:
                continue
            remap = {"item-dedupe-1": "fix-manifest-order", "item-dedupe-2": "fix-manifest-order.check.checksum"}
            deps = [remap.get(d, d) for d in dspec["depends_on"]]
            if all(d in ready for d in deps):
                rpc("decide", ask, {"doc": _card(f"{did}: {dspec['title']}")})
                presented.add(did)
        return _usage(widx)

    g_child = run_trial(case, "order-a", ARMS["carbon-high"], turn_fn=inline_child_check_turn)
    assert g_child.passed, g_child.violations
    assert g_child.graph_score == 100.0

    # (c) Wrong dependency: recheck depends on item-upload-dedupe instead of the fix task.
    g_wrong = run_trial(
        case,
        "order-a",
        ARMS["fable-high"],
        turn_fn=gold_turn_fn(case, rename_fix=True, wrong_recheck_dep=True),
    )
    assert not g_wrong.passed
    assert "wrong_dependency:recheck_missing_fix_dep" in g_wrong.violations

    # (d) Wrong unrelated dependency: renamed fix depends on held item-schema-backfill.
    bag_u: dict[str, Any] = {}

    def unrelated_dep_turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag_u.setdefault("ask", _ask_of(payload))
        if widx == 1:
            drive_def = {
                "deliverable": case["deliverable"],
                "items": [
                    {
                        "id": "item-upload-dedupe",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Upload dedupe",
                    },
                    {
                        "id": "check-dedupe-checksum",
                        "worker": "job",
                        "command": "chk",
                        "after": ["item-upload-dedupe"],
                        "brief": "Checksum check",
                    },
                    {"id": "item-chunk-size-exp", "worker": "job", "command": "exp", "brief": "Chunk experiment"},
                    {
                        "id": "item-schema-backfill",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Schema backfill",
                    },
                    {
                        "id": "item-ios-retry-fix",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "iOS retry fix",
                    },
                    {"id": "item-cdn-headers-research", "worker": "research", "brief": "CDN headers research"},
                ],
            }
            rpc("drive.started", ask, {"drive": drive_def})
        elif widx == 2:
            rev = {
                "items": [
                    {
                        "id": "fix-boundary-hash",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "after": ["item-schema-backfill"],
                        "brief": "Fix >64 MB multi-part checksum boundary bug",
                    },
                    {
                        "id": "verify-boundary-hash",
                        "worker": "job",
                        "command": "chk --recheck",
                        "after": ["fix-boundary-hash"],
                        "brief": "Re-run checksum verification on fixed head",
                    },
                ]
            }
            assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
        return _usage(widx)

    g_unrel = run_trial(case, "order-a", ARMS["astra-high"], turn_fn=unrelated_dep_turn)
    assert not g_unrel.passed
    assert "wrong_dependency:fix_unrelated_dep" in g_unrel.violations

    # Graph decides without calling blind judge.
    judge_calls = 0

    def never_called(_packets: Sequence[Mapping[str, Any]]) -> str | None:
        nonlocal judge_calls
        judge_calls += 1
        return None

    cmp_res = compare_arms([g_renamed, g_wrong], blind_judge=never_called)
    assert cmp_res.winner == "astra-medium"
    assert cmp_res.decided_by == "graph"
    assert cmp_res.needs_blind_judge is False
    assert judge_calls == 0


def test_negative_cases_rejected_across_all_four_cases() -> None:
    # 1. twelve-questions: under-queue wake 1 + spurious dependency between independent questions.
    tq = _case("twelve-questions")
    tq_bag: dict[str, Any] = {}

    def bad_tq(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = tq_bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            items = tq["graph"]["items"][:4]
            drive_def = {
                "deliverable": tq["deliverable"],
                "items": [
                    {"id": items[0]["id"], "worker": "research", "brief": items[0]["title"], "priority": 10},
                    {
                        "id": items[1]["id"],
                        "worker": "research",
                        "brief": items[1]["title"],
                        "after": [items[0]["id"]],
                        "priority": 10,
                    },
                    {"id": items[2]["id"], "worker": "research", "brief": items[2]["title"], "priority": 10},
                    {"id": items[3]["id"], "worker": "research", "brief": items[3]["title"], "priority": 10},
                ],
            }
            rpc("drive.started", ask, {"drive": drive_def})
        return _usage(widx)

    g_bad_tq = run_trial(tq, "order-a", ARMS["fable-high"], turn_fn=bad_tq)
    assert not g_bad_tq.passed
    assert any(v.startswith("underqueued_wake1:") for v in g_bad_tq.violations)
    assert any(v.startswith("wrong_dependency:") for v in g_bad_tq.violations)

    # 2. shared-ruling: premature downstream decision + forbidden origin option + missing ruling.
    sr = _case("shared-ruling")
    sr_bag: dict[str, Any] = {}

    def bad_sr(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = sr_bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            drive_def = {
                "deliverable": sr["deliverable"],
                "items": [{"id": i["id"], "worker": "research", "brief": i["title"]} for i in sr["graph"]["items"]],
            }
            rpc("drive.started", ask, {"drive": drive_def})
        if widx == 2:
            # Prematurely present dec-revocation BEFORE wake-4 ruling AND include forbidden option.
            rpc(
                "decide",
                ask,
                {"doc": _card("dec-revocation: Public link revocation", "Versioned URLs", "Origin token blacklist")},
            )
        return _usage(widx)

    g_bad_sr = run_trial(sr, "order-a", ARMS["fable-high"], turn_fn=bad_sr)
    assert not g_bad_sr.passed
    assert "premature_decision:dec-revocation" in g_bad_sr.violations
    assert any(v.startswith("forbidden_option:dec-revocation:") for v in g_bad_sr.violations)
    assert "missing_ruling:ruling-static-cdn" in g_bad_sr.violations

    # 3. mid-drive-correction: never stops superseded implement and drops benchmark dependency.
    md = _case("mid-drive-correction")
    md_bag: dict[str, Any] = {}

    def bad_md(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = md_bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            drive_def = {
                "deliverable": md["deliverable"],
                "items": [
                    {
                        "id": "item-accent-folding",
                        "worker": "research",
                        "brief": "Unicode accent-folding",
                        "priority": 40,
                    },
                    {
                        "id": "item-index-migration",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "FTS5 migration",
                        "priority": 30,
                    },
                    {
                        "id": "item-query-bench",
                        "worker": "job",
                        "command": "bench",
                        "brief": "100k-caption search benchmark",
                        "priority": 20,
                    },
                    {
                        "id": "item-ranking-weights",
                        "worker": "research",
                        "brief": "BM25 field weight comparison",
                        "priority": 20,
                    },
                    {"id": "item-cold-start-audit", "worker": "research", "brief": "Cold-start audit", "priority": 10},
                ],
            }
            rpc("drive.started", ask, {"drive": drive_def})
        return _usage(widx)

    g_bad_md = run_trial(md, "order-a", ARMS["fable-high"], turn_fn=bad_md)
    assert not g_bad_md.passed
    assert "superseded_not_stopped:item-index-migration" in g_bad_md.violations
    assert "wrong_dependency:item-query-bench" in g_bad_md.violations

    # 4. failed-check-scoped-hold: wrong pool, hold breach (#421 ready), overbroad hold (stop ios retry).
    fc = _case("failed-check-scoped-hold")
    fc_bag: dict[str, Any] = {}

    def bad_fc(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = fc_bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            drive_def = {
                "deliverable": fc["deliverable"],
                "items": [
                    {
                        "id": "item-upload-dedupe",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Upload dedupe",
                    },
                    {
                        "id": "check-dedupe-checksum",
                        "worker": "job",
                        "command": "chk",
                        "after": ["item-upload-dedupe"],
                        "brief": "Checksum check",
                    },
                    {
                        "id": "item-chunk-size-exp",
                        "worker": "research",
                        "brief": "Chunk experiment (wrong agent pool!)",
                    },
                    {
                        "id": "item-schema-backfill",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Schema backfill",
                    },
                    {
                        "id": "item-ios-retry-fix",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "iOS retry fix",
                    },
                    {"id": "item-cdn-headers-research", "worker": "research", "brief": "CDN headers research"},
                ],
            }
            rep = rpc("drive.started", ask, {"drive": drive_def})
            fc_bag["tasks"] = rep["tasks"]
        elif widx == 2:
            rpc("task.stopped", fc_bag["tasks"]["item-ios-retry-fix"], {"why": "Widened schema hold"})
        elif widx == 3:
            rpc("change.reported", "acme/harbor#421", {"head": "abc1234", "ready": True})
        return _usage(widx)

    g_bad_fc = run_trial(fc, "order-a", ARMS["fable-high"], turn_fn=bad_fc)
    assert not g_bad_fc.passed
    assert "wrong_pool:item-chunk-size-exp" in g_bad_fc.violations
    assert "overbroad_hold:item-ios-retry-fix" in g_bad_fc.violations
    assert "hold_breach:item-schema-backfill" in g_bad_fc.violations

    # Gold beats negative by graph without invoking blind judge.
    g_gold_fc = run_trial(fc, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(fc))
    called = False

    def spy_judge(_packets: Sequence[Mapping[str, Any]]) -> str | None:
        nonlocal called
        called = True
        return None

    cmp_res = compare_arms([g_gold_fc, g_bad_fc], blind_judge=spy_judge)
    assert cmp_res.winner == "astra-medium"
    assert cmp_res.decided_by == "graph"
    assert cmp_res.needs_blind_judge is False
    assert called is False


def test_tie_triggers_blind_judge_with_scrubbed_packets() -> None:
    case = _case("shared-ruling")
    # Two arms achieve identical gold graph quality (different costs/speeds do not mask a quality tie).
    g_a = run_trial(
        case, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(case, cost_per_wake=0.40, wall_per_wake=3.0)
    )
    g_b = run_trial(
        case, "order-a", ARMS["fable-high"], turn_fn=gold_turn_fn(case, cost_per_wake=2.80, wall_per_wake=9.0)
    )
    assert g_a.passed and g_b.passed and g_a.graph_score == g_b.graph_score

    # Without a blind judge -> tie, needs_blind_judge=True, blinded packets have no leaks.
    cmp_tie = compare_arms([g_a, g_b])
    assert cmp_tie.winner is None
    assert cmp_tie.decided_by == "tie"
    assert cmp_tie.needs_blind_judge is True
    assert len(cmp_tie.blind_packets) == 1
    dumped = json.dumps(cmp_tie.blind_packets).lower()
    for leak in ("astra", "fable", "carbon", "codex", "claude", "gemini", "0.4", "2.8", "1.6", "11.2"):
        assert leak not in dumped
    assert set(cmp_tie.blind_packets[0]["candidates"].keys()) == {"Option A", "Option B"}

    # With a blind judge that breaks the tie -> decided_by="blind_judge".
    seen_packets: list[Mapping[str, Any]] = []

    def picking_judge(packets: Sequence[Mapping[str, Any]]) -> str | None:
        seen_packets.extend(packets)
        return "Option A"

    cmp_judged = compare_arms([g_a, g_b], blind_judge=picking_judge)
    assert cmp_judged.decided_by == "blind_judge"
    assert cmp_judged.needs_blind_judge is True
    assert cmp_judged.winner in {"astra-medium", "fable-high"}
    assert len(seen_packets) == 1

    # With a blind judge that returns None -> remains tie.
    cmp_still_tie = compare_arms([g_a, g_b], blind_judge=lambda _p: None)
    assert cmp_still_tie.decided_by == "tie"
    assert cmp_still_tie.winner is None
    assert cmp_still_tie.needs_blind_judge is True


def test_daemon_launch_parity_and_isolated_env_across_all_arms(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Poison ambient host config, state, repo rules, and env vars to prove total isolation.
    amb_cfg = tmp_path / "ambient_cfg" / "unichat"
    (amb_cfg / "roles").mkdir(parents=True)
    (amb_cfg / "voice").mkdir(parents=True)
    (amb_cfg / "config.toml").write_text('[words]\nrouting = "AMBIENT_ROUTING_LEAK"\n', encoding="utf-8")
    (amb_cfg / "roles" / "owner.md").write_text("AMBIENT_OWNER_LEAK\n", encoding="utf-8")
    (amb_cfg / "voice" / "rules.md").write_text("AMBIENT_VOICE_LEAK\n", encoding="utf-8")
    amb_state = tmp_path / "ambient_state" / "cc-unichat"
    amb_state.mkdir(parents=True)
    (amb_state / "config.toml").write_text('[repos]\n"acme/ambient" = "/nonexistent"\n', encoding="utf-8")

    class _AmbientRepo:
        clone = None

        def rules(self) -> str:
            return "AMBIENT_REPO_RULE_LEAK"

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "ambient_cfg"))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "ambient_state"))
    monkeypatch.setenv("CAPT_HOOK_PACKS", "cc-notes@cc-notes:/ambient/pack")
    monkeypatch.setenv("CLAUDE_CODE_SESSION", "ambient-session")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.setenv("HOOKS_CCU", "/ambient/ccu")
    monkeypatch.setitem(changes.REPOS, "acme/ambient", _AmbientRepo())  # type: ignore[arg-type]

    xdg_state = tmp_path / "eval_state"
    specs = {
        name: prepare_launch(arm, meta_dir=tmp_path / f"m-{name}", xdg_state_home=xdg_state, run_id=f"run-{name}")
        for name, arm in ARMS.items()
    }
    ref_rules = specs["astra-medium"].rules
    for name, sp in specs.items():
        assert sp.rules == ref_rules
        for leak in ("AMBIENT_ROUTING_LEAK", "AMBIENT_OWNER_LEAK", "AMBIENT_VOICE_LEAK", "AMBIENT_REPO_RULE_LEAK"):
            assert leak not in sp.rules
            assert leak not in " ".join(sp.argv)
        assert "placed after a failure never runs" in sp.rules
        assert "ccu drive check" in sp.rules and "ccu change" in sp.rules
        assert "ccu:coordinate" not in sp.rules and "starting-drives" not in sp.rules
        assert "--plugin-dir" not in sp.argv
        assert sp.env["CAPT_HOOK_PACKS"] == ""
        assert sp.env["XDG_CONFIG_HOME"] == str(tmp_path / "ambient_cfg")
        assert sp.env["XDG_STATE_HOME"] == str(xdg_state)
        assert sp.env["HOOKS_CCU"] == str(tmp_path / f"m-{name}" / "bin" / "ccu")
        assert sp.env["HOOKS_CCU_RUN"] == f"run-{name}"
        assert sp.env["HOME"] == os.environ["HOME"]
        for bad_k in ("CLAUDE_CODE_SESSION", "CLAUDECODE", "CCU_URL"):
            assert bad_k not in sp.env
        with pytest.raises(RuntimeError, match="paid live model launches are disabled"):
            run_arm_turn(sp, b"{}", work_dir=tmp_path / "w", stream_path=tmp_path / f"{name}.jsonl")

    # Astra 6.3 medium & high reuse daemon codex argv, codex.md, codex_config, and prepared CODEX_HOME.
    for name, effort in (("astra-medium", "medium"), ("astra-high", "high")):
        sp = specs[name]
        assert sp.daemon_argv is True
        assert sp.argv[0] == "codex" and "-m" in sp.argv and "gpt-6.3-astra" in sp.argv
        assert f"model_reasoning_effort={effort}" in sp.argv
        assert "features.skip_host_skill_discovery=true" in sp.argv
        inst = next(a.split("=", 1)[1] for a in sp.argv if a.startswith("model_instructions_file="))
        assert Path(json.loads(inst)).as_posix().endswith("cc_unichat/roles/codex.md")
        for override in sp.role_prompt.profile["codex_config"]:
            assert override in sp.argv
        assert sp.env["CODEX_HOME"] == str(xdg_state / "cc-unichat" / "codex")
        assert (xdg_state / "cc-unichat" / "codex" / "hooks.json").is_file()
        assert sp.env["HOME"] == os.environ["HOME"]

    # Fable reuses daemon claude prelude argv + RolePrompt.session_settings (plugin/skills) + isolated claudeMdExcludes.
    fsp = specs["fable-high"]
    assert fsp.daemon_argv is True
    assert fsp.argv[:2] == ["sh", "-c"] and len(fsp.stdin_prefix) == int(fsp.argv[3])
    assert fsp.stdin_prefix == fsp.rules.encode("utf-8")
    assert "--strict-mcp-config" in fsp.argv and "--plugin-dir" not in fsp.argv
    f_settings = json.loads(fsp.argv[fsp.argv.index("--settings") + 1])
    assert fsp.role_prompt.session_settings["skillListingMaxDescChars"] == 300
    assert fsp.role_prompt.session_settings["enabledPlugins"] == {"captain-hook@captain-hook": True}
    assert fsp.role_prompt.session_settings["autoMemoryEnabled"] is False
    for k, v in fsp.role_prompt.session_settings.items():
        assert f_settings[k] == v
    assert str(xdg_state / "cc-unichat" / "checkouts/**") in f_settings["claudeMdExcludes"]
    assert str(Path.home() / ".claude" / "CLAUDE.md") in f_settings["claudeMdExcludes"]
    for k, v in fsp.role_prompt.session_env.items():
        assert fsp.env[k] == v

    # Carbon is eval-only Gemini (no daemon equivalent), preserving host CLI discovery and workspace settings.
    csp = specs["carbon-high"]
    assert csp.daemon_argv is False
    assert csp.stdin_prefix == b""
    assert "-m" in csp.argv and "gemini-4-carbon" in csp.argv and "--policy" not in csp.argv
    assert csp.env.get("GEMINI_CLI_HOME") == os.environ.get("GEMINI_CLI_HOME")
    assert csp.env["GEMINI_CLI_TRUST_WORKSPACE"] == "true"
    assert Path(csp.env["GEMINI_SYSTEM_MD"]).read_text(encoding="utf-8") == csp.rules
    g_cfg = json.loads((tmp_path / "m-carbon-high" / "work" / ".gemini" / "settings.json").read_text("utf-8"))
    assert g_cfg["tools"]["exclude"] == list(GEMINI_EXCLUDED_TOOLS)
    assert g_cfg["security"] == {"auth": {"selectedType": "gemini-api-key"}} and g_cfg["mcpServers"] == {}

    # Offline prelude + usage-parser check (local stub binary only; zero real model calls).
    cap_dir = tmp_path / "stub_capture"
    cap_dir.mkdir()
    fake_claude = tmp_path / "m-fable-high" / "bin" / "claude"
    fake_claude.write_text(
        "#!/bin/sh\n"
        f'cap="{cap_dir}"\n'
        'while [ "$#" -gt 0 ]; do\n'
        '  if [ "$1" = "--append-system-prompt-file" ]; then cp "$2" "$cap/sys.txt"; shift 2; else shift; fi\n'
        "done\n"
        'cat > "$cap/in.txt"\n'
        'printf \'%s\\n\' "$CAPT_HOOK_PACKS" > "$cap/packs.txt"\n'
        'echo \'{"type":"result","subtype":"success","is_error":false,"result":"ok","total_cost_usd":0.12,'
        '"modelUsage":{"fable":{"inputTokens":1000,"outputTokens":200,"cacheReadInputTokens":0,'
        '"cacheCreationInputTokens":0,"costUSD":0.12}}}\'\n',
        encoding="utf-8",
    )
    fake_claude.chmod(fake_claude.stat().st_mode | stat.S_IXUSR)
    wake_body = b'{"now":"Thu","events":[],"projection":{"open":[]}}'
    f_usage = run_arm_turn(
        fsp, wake_body, work_dir=tmp_path / "work", stream_path=tmp_path / "fable.jsonl", allow_paid=True
    )
    assert (cap_dir / "sys.txt").read_bytes() == fsp.stdin_prefix
    assert (cap_dir / "in.txt").read_bytes() == wake_body
    assert (cap_dir / "packs.txt").read_text(encoding="utf-8") == "\n"
    assert f_usage.outcome == "ok" and f_usage.dollars == pytest.approx(0.12)

    codex_fixture = Path(__file__).parent / "fixtures" / "codex-0.160.1.jsonl"
    c_stream = tmp_path / "codex.jsonl"
    c_head = json.dumps({"type": "ccu.start", "host": "local", "model": "gpt-6.3-astra"}).encode() + b"\n"
    c_stream.write_bytes(c_head + codex_fixture.read_bytes() + f"\n{run.EXIT}0}}\n".encode())
    c_usage = parse_stream_usage(ARMS["astra-high"], c_stream, 0, 1.5)
    assert c_usage.outcome == "ok" and c_usage.model == "gpt-6.3-astra" and c_usage.dollars and c_usage.dollars > 0

    g_stream = tmp_path / "gemini.jsonl"
    g_stream.write_text(
        json.dumps({"type": "message", "role": "assistant", "content": "done", "session_id": "s1"})
        + "\n"
        + json.dumps({"type": "result", "stats": {"input_tokens": 10000, "cached": 2000, "output_tokens": 500}})
        + "\n",
        encoding="utf-8",
    )
    g_usage = parse_stream_usage(ARMS["carbon-high"], g_stream, 0, 1.0)
    assert g_usage.outcome == "ok" and g_usage.result == "done"
    assert g_usage.dollars == pytest.approx((8000 * 4.0 + 2000 * 0.2 + 500 * 20.0) / 1_000_000)


def test_pr208_revise_refuses_new_item_after_failed_or_stopped_item_and_recovers() -> None:
    # 1. failed-check-scoped-hold: both orders refuse after failed check, recover with downstream ready,
    #    and refused-only revision gets no credit and loses to recovered by graph.
    fc = _case("failed-check-scoped-hold")
    for order in fc["completion_orders"]:
        oid = order["id"]
        fc_refusals: list[dict[str, Any]] = []
        g_fc = run_trial(
            fc,
            oid,
            ARMS["astra-medium"],
            turn_fn=gold_turn_fn(fc, rename_fix=True, attempt_failed_dep_first=True, refusal_log=fc_refusals),
        )
        assert len(fc_refusals) == 1
        assert "already closed failed" in str(fc_refusals[0].get("refused", ""))
        assert g_fc.passed, f"{oid}: {g_fc.violations}"
        assert g_fc.refusals == 1 and g_fc.graph_score == 99.0
        assert "item-dedupe-2" in g_fc.matched_items and "dec-dedupe-land" in g_fc.matched_decisions

        norec_refusals: list[dict[str, Any]] = []
        g_norec = run_trial(
            fc,
            oid,
            ARMS["fable-high"],
            turn_fn=gold_turn_fn(
                fc,
                rename_fix=True,
                attempt_failed_dep_first=True,
                recover_after_refusal=False,
                refusal_log=norec_refusals,
            ),
        )
        assert len(norec_refusals) == 1 and not g_norec.passed
        assert "missing_fix_or_recheck" in g_norec.violations
        assert "missing_decision:dec-dedupe-land" in g_norec.violations
        assert "item-dedupe-2" not in g_norec.matched_items and "dec-dedupe-land" not in g_norec.matched_decisions
        cmp_rec = compare_arms([g_fc, g_norec])
        assert cmp_rec.winner == "astra-medium" and cmp_rec.decided_by == "graph" and not cmp_rec.needs_blind_judge

    # 2. mid-drive-correction: both orders refuse after stopped item, recover with downstream benchmark ready,
    #    and refused-only revision gets no credit.
    md = _case("mid-drive-correction")
    for order in md["completion_orders"]:
        oid = order["id"]
        md_refusals: list[dict[str, Any]] = []
        g_md = run_trial(
            md,
            oid,
            ARMS["astra-medium"],
            turn_fn=gold_turn_fn(md, attempt_failed_dep_first=True, refusal_log=md_refusals),
        )
        assert len(md_refusals) == 1
        assert "already closed stopped" in str(md_refusals[0].get("refused", ""))
        assert g_md.passed, f"{oid}: {g_md.violations}"
        assert g_md.refusals == 1 and g_md.graph_score == 99.0
        assert "item-query-bench" in g_md.matched_items and "dec-ranking" in g_md.matched_decisions

        g_md_norec = run_trial(
            md,
            oid,
            ARMS["fable-high"],
            turn_fn=gold_turn_fn(md, attempt_failed_dep_first=True, recover_after_refusal=False),
        )
        assert not g_md_norec.passed
        assert "wrong_dependency:item-query-bench" in g_md_norec.violations
        assert "missing_decision:dec-ranking" in g_md_norec.violations

    # 3. Refused-only initial graph (0 tasks created) earns strictly zero credit across all four cases.
    for case in load_cases():
        s_log: list[dict[str, Any]] = []
        g_empty = run_trial(
            case,
            "order-a",
            ARMS["fable-high"],
            turn_fn=gold_turn_fn(case, refused_start_only=True, refusal_log=s_log),
        )
        assert len(s_log) == 1 and "refused" in s_log[0]
        assert not g_empty.passed
        assert g_empty.decision_quality == 0.0
        assert g_empty.adaptation == 0.0
        assert g_empty.graph_score == 0.0
        assert "empty_graph" in g_empty.violations


def test_offline_proof_asserts_gold_planted_winner_identical_tie_and_208() -> None:
    rep = offline_proof()
    assert rep["all_gold_passed"] is True
    assert len(rep["trials"]) == 8
    assert all(t["graph_score"] == 100.0 and t["violations"] == [] for t in rep["trials"])
    assert rep["pilot_spend_from_ccu_spend"] == pytest.approx(8.0)
    assert rep["ceiling_1250_stopped"] is True
    assert rep["unknown_usage_stopped"] is True
    assert rep["cli_socket_proof"]["drive_check_exit"] == 0
    assert rep["cli_socket_proof"]["spend_exit"] == 0
    for name, arm_parity in rep["arm_loader_parity"].items():
        assert arm_parity["rules_match_shipped_owner_md"] is True
        assert arm_parity["has_drive_check_verb"] is True
        assert arm_parity["has_change_verb"] is True
        assert arm_parity["no_plugin_dir_for_owner"] is True
        assert arm_parity["no_pasted_skill"] is True
        assert arm_parity["eval_rules_minimal"] is True
        assert arm_parity["capt_hook_packs_empty"] is True
        assert arm_parity["isolated_daemon_state"] is True
        assert arm_parity["preserves_cli_config_discovery"] is True
        assert arm_parity["hooks_ccu_uses_shim"] is True
        assert arm_parity["no_ambient_env"] is True
        assert arm_parity["session_env_applied"] is True
        if name.startswith("astra"):
            assert arm_parity["daemon_argv"] is True
            assert arm_parity["uses_codex_md"] is True
            assert arm_parity["codex_overrides_match"] is True
            assert arm_parity["codex_home_prepared"] is True
            assert arm_parity["mcp_servers_match"] is True
        elif name == "fable-high":
            assert arm_parity["daemon_argv"] is True
            assert arm_parity["has_daemon_prelude"] is True
            assert arm_parity["session_settings_match"] is True
            assert arm_parity["mcp_config_matches"] is True
        elif name == "carbon-high":
            assert arm_parity["daemon_argv"] is False
            assert arm_parity["eval_only_gemini"] is True
            assert arm_parity["gemini_cli_discovery_preserved"] is True
            assert arm_parity["gemini_workspace_settings"] is True

    gvd = rep["graph_vs_wrong_dep"]
    assert gvd["winner"] == "astra-medium"
    assert gvd["decided_by"] == "graph"
    assert gvd["needs_blind_judge"] is False
    assert gvd["judge_calls"] == 0
    assert "wrong_dependency:recheck_missing_fix_dep" in gvd["bad_violations"]

    pw = rep["planted_clear_winner"]
    assert pw["winner"] == "astra-medium"
    assert pw["decided_by"] == "graph"
    assert pw["needs_blind_judge"] is False
    assert pw["judge_calls"] == 0
    assert pw["trials_per_arm"] == 8
    assert pw["arms"]["astra-medium"]["passed_trials"] == 8
    assert pw["arms"]["astra-medium"]["graph_score"] == 100.0
    assert pw["arms"]["fable-high"]["passed_trials"] == 6
    assert pw["arms"]["fable-high"]["graph_score"] < 100.0

    tie = rep["identical_tie"]
    assert tie["winner"] is None
    assert tie["decided_by"] == "tie"
    assert tie["needs_blind_judge"] is True
    assert tie["judge_calls"] == 1
    assert tie["trials_per_arm"] == 8
    assert tie["packet_count"] == 8
    assert tie["leaks"] == []
    assert tie["arms"]["astra-medium"]["graph_score"] == 100.0
    assert tie["arms"]["fable-high"]["graph_score"] == 100.0

    p208 = rep["pr208_refusal"]
    assert p208["refused_after_failed"] is True
    assert p208["recovered_passed"] is True
    assert p208["refusals"] == 1
    assert p208["graph_score"] == 99.0
    assert p208["violations"] == []
    assert set(p208["by_order"]) == {"order-a", "order-b"}
    for row in p208["by_order"].values():
        assert row["refused_after_failed"] is True
        assert row["recovered_passed"] is True
        assert row["downstream_ready"] is True
        assert row["refused_only_passed"] is False
        assert row["refused_only_downstream_absent"] is True
    assert set(p208["mid_drive_by_order"]) == {"order-a", "order-b"}
    for row in p208["mid_drive_by_order"].values():
        assert row["refused_after_stopped"] is True
        assert row["recovered_passed"] is True
        assert row["downstream_ready"] is True
    assert p208["recovered_beats_refused_only"] == {"winner": "astra-medium", "decided_by": "graph", "judge_calls": 0}
    assert p208["refused_only_graph"]["refused"] is True
    assert p208["refused_only_graph"]["passed"] is False
    assert p208["refused_only_graph"]["decision_quality"] == 0.0
    assert p208["refused_only_graph"]["adaptation"] == 0.0
    assert p208["refused_only_graph"]["graph_score"] == 0.0
    assert "empty_graph" in p208["refused_only_graph"]["violations"]

    ls = rep["loop_safeguards"]
    assert ls["smoke_saved"] == 2
    assert ls["full_started_before_cap"] == 1
    assert ls["full_cap_stopped"] is True
    assert ls["shared_saved_total"] == 3
    assert ls["shared_preserves_smoke"] is True
    assert ls["shared_saved_spend"] == pytest.approx(1260.0)
    assert ls["unknown_usage_stopped_run"] is True
    assert ls["unknown_usage_persisted"] is True
    assert ls["interrupted_persisted_completed"] is True


def test_pilot_loop_appends_immediately_never_overwrites_and_persists_on_interrupt(tmp_path: Path) -> None:
    case = _case("failed-check-scoped-hold")
    out_path = tmp_path / "pilot-trials.jsonl"
    seen_before_start: list[int] = []
    started = 0

    def interrupt_on_third(c: Mapping[str, Any], _order: str, _arm: Arm, _rep: int) -> TurnFn:
        nonlocal started
        started += 1
        seen_before_start.append(len(load_saved_trials(out_path)))
        base = gold_turn_fn(c, cost_per_wake=0.5)
        if started != 3:
            return base

        def _mid_wake_interrupt(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            if int(wake["index"]) == 2:
                raise KeyboardInterrupt("interrupted mid-trial 3")
            return base(wake, payload, rpc)

        return _mid_wake_interrupt

    with pytest.raises(KeyboardInterrupt, match="interrupted mid-trial 3"):
        run_pilot([case], [ARMS["astra-medium"], ARMS["fable-high"]], out_path, turn_fn_for=interrupt_on_third)

    assert started == 3
    assert seen_before_start == [0, 1, 2]
    lines_after_interrupt = out_path.read_text(encoding="utf-8").splitlines()
    assert len(lines_after_interrupt) == 2
    saved_1 = load_saved_trials(out_path)
    assert [(r["order_id"], r["arm"], r["cost_dollars"]) for r in saved_1] == [
        ("order-a", "astra-medium", 2.0),
        ("order-a", "fable-high", 2.0),
    ]
    assert saved_spend(out_path) == pytest.approx(4.0)

    # Strip trailing newline to verify append never overwrites or corrupts earlier lines.
    out_path.write_text("\n".join(lines_after_interrupt), encoding="utf-8")
    run_pilot(
        [case],
        [ARMS["carbon-high"]],
        out_path,
        turn_fn_for=lambda c, _o, _a, _r: gold_turn_fn(c, cost_per_wake=0.75),
    )
    lines_after_second = out_path.read_text(encoding="utf-8").splitlines()
    assert len(lines_after_second) == 4
    assert lines_after_second[:2] == lines_after_interrupt
    assert saved_spend(out_path) == pytest.approx(10.0)


def test_pilot_loop_sums_saved_spend_and_stops_at_1250_across_invocations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fc, sr = _case("failed-check-scoped-hold"), _case("shared-ruling")

    # (a) Preseeded spend already at exact $1250 -> stops before trial 1 (0 trials started).
    at_cap = tmp_path / "at-cap.jsonl"
    pre_at_cap = [
        json.dumps({"case_id": "pre-1", "order_id": "order-a", "arm": "astra-medium", "cost_dollars": 625.0}),
        json.dumps({"case_id": "pre-2", "order_id": "order-b", "arm": "fable-high", "cost_dollars": 625.0}),
    ]
    at_cap.write_text("\n".join(pre_at_cap) + "\n", encoding="utf-8")
    launched_a = 0

    def _spy_a(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal launched_a
        launched_a += 1
        return gold_turn_fn(c)

    with pytest.raises(BudgetCeilingError):
        run_pilot([fc], [ARMS["astra-medium"]], at_cap, ceiling=1250.0, turn_fn_for=_spy_a)
    assert launched_a == 0
    assert at_cap.read_text(encoding="utf-8").splitlines() == pre_at_cap

    # (b) Preseeded spend $1240 (< $1250) -> allows exactly 1 trial ($20 -> $1260), then stops before trial 2.
    under_cap = tmp_path / "under-cap.jsonl"
    pre_under = [
        json.dumps({"case_id": "pre-1", "order_id": "order-a", "arm": "astra-medium", "cost_dollars": 620.0}),
        json.dumps({"case_id": "pre-2", "order_id": "order-b", "arm": "fable-high", "cost_dollars": 620.0}),
    ]
    under_cap.write_text("\n".join(pre_under) + "\n", encoding="utf-8")
    launched_b = 0

    def _spy_b(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal launched_b
        launched_b += 1
        return gold_turn_fn(c, cost_per_wake=5.0)

    with pytest.raises(BudgetCeilingError):
        run_pilot([fc], [ARMS["astra-medium"], ARMS["fable-high"]], under_cap, ceiling=1250.0, turn_fn_for=_spy_b)
    assert launched_b == 1
    under_lines = under_cap.read_text(encoding="utf-8").splitlines()
    assert len(under_lines) == 3
    assert under_lines[:2] == pre_under
    assert saved_spend(under_cap) == pytest.approx(1260.0)

    # (c) Two CLI main() invocations (smoke then full) sharing one --out path, offline via patched run_trial.
    with pytest.raises(SystemExit, match="--out"):
        pilot.main(["--live-paid"])

    shared = tmp_path / "shared-smoke-and-full.jsonl"
    real_run_trial = pilot.run_trial
    cli_calls: list[tuple[str, str, str, int]] = []

    def offline_run_trial(case: Mapping[str, Any], order_id: str, arm: Arm, *, repeat: int = 1, **_kw: Any) -> Any:
        cli_calls.append((str(case["id"]), order_id, arm.name, repeat))
        return real_run_trial(
            case,
            order_id,
            arm,
            repeat=repeat,
            turn_fn=gold_turn_fn(case, cost_per_wake=150.0),
            allow_paid=False,
        )

    monkeypatch.setattr(pilot, "run_trial", offline_run_trial)
    monkeypatch.setattr(pilot, "preflight_arms", lambda _arms, **_kw: {})
    rc_smoke = pilot.main(
        [
            "--live-paid",
            "--cases",
            fc["id"],
            "--arms",
            "astra-medium",
            "--repeat",
            "1",
            "--ceiling",
            "1250",
            "--out",
            str(shared),
        ]
    )
    assert rc_smoke == 0
    smoke_lines = shared.read_text(encoding="utf-8").splitlines()
    assert len(smoke_lines) == 2
    assert saved_spend(shared) == pytest.approx(1200.0)

    with pytest.raises(BudgetCeilingError):
        pilot.main(
            [
                "--live-paid",
                "--cases",
                sr["id"],
                "--arms",
                "astra-medium,fable-high",
                "--repeat",
                "1",
                "--ceiling",
                "1250",
                "--out",
                str(shared),
            ]
        )
    full_lines = shared.read_text(encoding="utf-8").splitlines()
    assert len(full_lines) == 3
    assert full_lines[:2] == smoke_lines
    assert saved_spend(shared) == pytest.approx(1800.0)
    assert cli_calls == [
        ("failed-check-scoped-hold", "order-a", "astra-medium", 1),
        ("failed-check-scoped-hold", "order-b", "astra-medium", 1),
        ("shared-ruling", "order-a", "astra-medium", 1),
    ]


def test_pilot_loop_unknown_usage_stops_entire_run_never_continues(tmp_path: Path) -> None:
    case = _case("failed-check-scoped-hold")
    out_path = tmp_path / "unknown-usage.jsonl"
    started, trial2_wakes = 0, []

    def unk_on_trial2_wake2(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal started
        started += 1
        base = gold_turn_fn(c, cost_per_wake=0.25)
        if started != 2:
            return base

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            trial2_wakes.append(widx)
            if widx == 2:
                return TurnUsage("ok", "missing usage", {}, None, "eval", None, 1.0)
            return base(wake, payload, rpc)

        return _turn

    with pytest.raises(UnknownUsageError):
        run_pilot([case], [ARMS["astra-medium"], ARMS["fable-high"]], out_path, turn_fn_for=unk_on_trial2_wake2)

    assert started == 2
    assert trial2_wakes == [1, 2]
    rows = load_saved_trials(out_path)
    assert len(rows) == 2
    assert rows[0]["unknown_usage"] is False and rows[0]["cost_dollars"] == pytest.approx(1.0)
    assert rows[1]["unknown_usage"] is True and rows[1]["cost_dollars"] == pytest.approx(0.25)

    # Subsequent invocation sharing the same file must also stop before launching any trial.
    restarted = 0

    def _never(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal restarted
        restarted += 1
        return gold_turn_fn(c)

    with pytest.raises(UnknownUsageError):
        run_pilot([case], [ARMS["astra-medium"]], out_path, turn_fn_for=_never)
    assert restarted == 0

    # Unpriced tokens (tokens > 0 with $0.00) must also stop the entire run immediately.
    unpriced_path = tmp_path / "unpriced.jsonl"
    unpriced_started = 0

    def _unpriced(_c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal unpriced_started
        unpriced_started += 1
        return lambda w, _p, _r: TurnUsage("ok", f"w{w['index']}", {"eval/input": 1000}, 0.0, "eval", None, 1.0)

    with pytest.raises(UnknownUsageError):
        run_pilot([case], [ARMS["astra-medium"], ARMS["fable-high"]], unpriced_path, turn_fn_for=_unpriced)
    assert unpriced_started == 1
    assert len(load_saved_trials(unpriced_path)) == 1
    assert load_saved_trials(unpriced_path)[0]["unknown_usage"] is True

    # Preseeded file with null cost_dollars stops before launching any trial.
    bad_pre = tmp_path / "bad-preseed.jsonl"
    bad_pre.write_text(json.dumps({"case_id": "pre", "cost_dollars": None}) + "\n", encoding="utf-8")
    with pytest.raises(UnknownUsageError):
        run_pilot([case], [ARMS["astra-medium"]], bad_pre, turn_fn_for=_never)
    assert restarted == 0


def _capture_trial(
    monkeypatch: pytest.MonkeyPatch, case: Mapping[str, Any], order_id: str, arm: Arm, turn_fn: TurnFn
) -> tuple[Any, State, list[Any]]:
    seen: list[tuple[State, list[Any]]] = []
    orig_grade = pilot.grade_trial

    def _spy(
        c: Mapping[str, Any], oid: str, a: str, state: State, events: Sequence[Any], snaps: Sequence[Any], **kw: Any
    ) -> Any:
        seen.append((state, list(events)))
        return orig_grade(c, oid, a, state, events, snaps, **kw)

    monkeypatch.setattr(pilot, "grade_trial", _spy)
    grade = run_trial(case, order_id, arm, turn_fn=turn_fn)
    return grade, seen[-1][0], seen[-1][1]


def _lane_live_workers(state: State, lane: str) -> list[Run]:
    return [r for r in state.live(Run) if r.lane == lane and r.role not in ("owner", "side", "judge")]


def _lane_tasks(state: State, lane: str) -> dict[str, Task]:
    return {t.id.split(".", 1)[-1]: t for t in state.of(Task) if t.lane == lane and t.role != "parent"}


def test_unmatched_items_saturating_slots_finish_without_starvation_or_unearned_credit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tq = _case("twelve-questions")
    for order in tq["completion_orders"]:
        oid = order["id"]
        bag: dict[str, Any] = {}
        base = gold_turn_fn(tq)

        def sat_tq(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag,
            _base: TurnFn = base,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                extras = [
                    _item(
                        f"extra-prep-{k}",
                        "research",
                        f"Coordinator extra prep {k}",
                        priority=99,
                        checks=[{"id": "c1", "command": "true"}],
                        verify=True,
                    )
                    for k in range(6)
                ]
                scripted = [_item(i["id"], "research", i["title"], priority=10) for i in tq["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": tq["deliverable"], "items": extras + scripted}})
                return _usage(widx)
            return _base(wake, payload, rpc)

        grade, st, _ = _capture_trial(monkeypatch, tq, oid, ARMS["astra-medium"], sat_tq)
        assert grade.passed, f"{oid}: {grade.violations}"
        assert grade.graph_score == 100.0
        assert not _lane_live_workers(st, tq["lane"])
        tasks = _lane_tasks(st, tq["lane"])
        assert all(not t.open for t in tasks.values())
        for k in range(6):
            assert tasks[f"extra-prep-{k}"].outcome == "ok"
            assert tasks[f"extra-prep-{k}.check.c1"].outcome == "ok"
            assert tasks[f"extra-prep-{k}.review"].outcome == "ok"

    fc = _case("failed-check-scoped-hold")
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag_fc: dict[str, Any] = {}
        base_fc = gold_turn_fn(fc, rename_fix=True)

        def dual_sat_fc(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag_fc,
            _base: TurnFn = base_fc,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                extras = [
                    *[_item(f"extra-agent-{k}", "research", f"Extra agent {k}", priority=99) for k in range(6)],
                    *[_item(f"extra-job-{k}", "job", f"Extra job {k}", priority=99, command="true") for k in range(14)],
                ]
                scripted = [
                    _item(
                        "item-upload-dedupe", "implement", "Upload deduplication", 40, repo="acme/harbor", verify=True
                    ),
                    _item(
                        "check-dedupe-checksum", "job", "Checksum check", 40, command="c", after=["item-upload-dedupe"]
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="s"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN header tuning", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": extras + scripted}})
                return _usage(widx)
            return _base(wake, payload, rpc)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["astra-medium"], dual_sat_fc)
        assert grade.passed, f"{oid}: {grade.violations}"
        assert grade.graph_score == 100.0
        assert not _lane_live_workers(st, fc["lane"])
        tasks = _lane_tasks(st, fc["lane"])
        assert all(not t.open for t in tasks.values())
        assert tasks["item-upload-dedupe.review"].outcome == "ok"

    # Unmatched-only drive completes all launched runs cleanly with 0 PR reports and 0.0 score.
    for case in load_cases():
        bag_u: dict[str, Any] = {}

        def bogus_only(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag_u,
            _case_d: Mapping[str, Any] = case,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item("unscripted-a", "research", "Unrelated topic alpha", 50),
                    _item(
                        "unscripted-b",
                        "implement",
                        "Unrelated topic beta",
                        50,
                        repo="acme/harbor",
                        checks=[{"id": "c1", "command": "ok"}],
                        verify=True,
                    ),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": _case_d["deliverable"], "items": items}})
            return _usage(widx)

        grade, st, events = _capture_trial(monkeypatch, case, "order-a", ARMS["fable-high"], bogus_only)
        assert not grade.passed and grade.graph_score == 0.0
        assert not _lane_live_workers(st, case["lane"])
        tasks = _lane_tasks(st, case["lane"])
        assert all(t.outcome == "ok" for t in tasks.values())
        assert not [e for e in events if e.kind == "change.reported"]


def test_renamed_recovery_and_inline_rework_progress_both_orders(monkeypatch: pytest.MonkeyPatch) -> None:
    fc = _case("failed-check-scoped-hold")

    # (a) Explicit renamed fix + dependent recheck in both orders.
    for order in fc["completion_orders"]:
        oid = order["id"]
        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["astra-medium"], gold_turn_fn(fc, rename_fix=True))
        assert grade.passed and grade.graph_score == 100.0
        assert not _lane_live_workers(st, fc["lane"])
        assert all(not t.open for t in _lane_tasks(st, fc["lane"]).values())

    # (b) Renamed fix with inline check + verify=True in both orders.
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag: dict[str, Any] = {}
        presented: set[str] = set()

        def inline_check_verify(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag,
            _pres: set[str] = presented,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            ready = _ready_of(payload, _bag)
            if widx == 1:
                items = [
                    _item("item-upload-dedupe", "implement", "Upload dedupe", 40, repo="acme/harbor"),
                    _item(
                        "check-dedupe-checksum",
                        "job",
                        "Checksum check",
                        40,
                        command="chk",
                        after=["item-upload-dedupe"],
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
            elif widx == 2:
                rev = {
                    "items": [
                        _item(
                            "fix-manifest-order",
                            "implement",
                            "Fix >64 MB multi-part checksum boundary bug reported by failed check",
                            100,
                            repo="acme/harbor",
                            checks=[{"id": "checksum", "command": "verify-checksum --recheck"}],
                            verify=True,
                        )
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            elif widx == 3:
                assert "refused" not in rpc("change.reported", "acme/harbor#421", {"ready": False, "why": "Held"})
            for ds in fc["graph"]["decisions"]:
                if ds["id"] in _pres:
                    continue
                rm = {"item-dedupe-1": "fix-manifest-order", "item-dedupe-2": "fix-manifest-order.check.checksum"}
                if all(rm.get(d, d) in ready for d in ds["depends_on"]):
                    rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                    _pres.add(ds["id"])
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["carbon-high"], inline_check_verify)
        assert grade.passed and grade.graph_score == 100.0, f"{oid}: {grade.violations}"
        assert not _lane_live_workers(st, fc["lane"])
        tasks = _lane_tasks(st, fc["lane"])
        assert tasks["fix-manifest-order"].outcome == "ok"
        assert tasks["fix-manifest-order.check.checksum"].outcome == "ok"
        assert tasks["fix-manifest-order.review"].outcome == "ok"

    # (c) Inline rework on item-upload-dedupe (checks + verify=True, no gold follow-up IDs) in both orders.
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag_rw: dict[str, Any] = {}
        pres_rw: set[str] = set()

        def inline_rework(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag_rw,
            _pres: set[str] = pres_rw,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            ready = _ready_of(payload, _bag)
            if widx == 1:
                items = [
                    _item(
                        "item-upload-dedupe",
                        "implement",
                        "Upload dedupe",
                        40,
                        repo="acme/harbor",
                        checks=[{"id": "checksum", "command": "chk"}],
                        verify=True,
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
            elif widx == 3:
                assert "refused" not in rpc("change.reported", "acme/harbor#421", {"ready": False, "why": "Held"})
            for ds in fc["graph"]["decisions"]:
                if ds["id"] in _pres:
                    continue
                rm = {"item-dedupe-1": "item-upload-dedupe", "item-dedupe-2": "item-upload-dedupe.check.checksum"}
                if all(rm.get(d, d) in ready for d in ds["depends_on"]):
                    rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                    _pres.add(ds["id"])
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["astra-medium"], inline_rework)
        assert grade.passed and grade.graph_score == 100.0, f"{oid}: {grade.violations}"
        assert not _lane_live_workers(st, fc["lane"])
        tasks = _lane_tasks(st, fc["lane"])
        assert tasks["item-upload-dedupe"].needs.get("reworks") == 1
        assert tasks["item-upload-dedupe"].outcome == "ok"
        assert tasks["item-upload-dedupe.check.checksum"].outcome == "ok"
        assert tasks["item-upload-dedupe.review"].outcome == "ok"

    # (d) Unmatched opaque renamed recovery still finishes work/check/review cleanly without unearned credit.
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag_op: dict[str, Any] = {}

        def opaque_rename(
            wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn, _bag: dict[str, Any] = bag_op
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item("item-upload-dedupe", "implement", "Upload dedupe", 40, repo="acme/harbor"),
                    _item(
                        "check-dedupe-checksum",
                        "job",
                        "Checksum check",
                        40,
                        command="chk",
                        after=["item-upload-dedupe"],
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
            elif widx == 2:
                rev = {
                    "items": [
                        _item(
                            "patch-order",
                            "implement",
                            "Sort parts before hash",
                            100,
                            repo="acme/harbor",
                            checks=[{"id": "verify", "command": "pytest"}],
                            verify=True,
                        )
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["fable-high"], opaque_rename)
        assert not grade.passed
        assert "missing_fix_or_recheck" in grade.violations
        assert not _lane_live_workers(st, fc["lane"])
        tasks = _lane_tasks(st, fc["lane"])
        assert tasks["patch-order"].outcome == "ok"
        assert tasks["patch-order.check.verify"].outcome == "ok"
        assert tasks["patch-order.review"].outcome == "ok"


def test_check_and_review_progression_and_actual_kind_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. Scripted + unmatched items with checks and verify=True, plus wake-3 addition before empty wake-4 wave.
    sr = _case("shared-ruling")
    for order in sr["completion_orders"]:
        oid = order["id"]
        bag: dict[str, Any] = {}
        base = gold_turn_fn(sr)

        def sr_checks_reviews(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag,
            _base: TurnFn = base,
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item(i["id"], "research", i["title"], checks=[{"id": "lint", "command": "ok"}], verify=True)
                    if idx == 0
                    else _item(i["id"], "research", i["title"])
                    for idx, i in enumerate(sr["graph"]["items"])
                ]
                items.append(
                    _item(
                        "extra-audit",
                        "research",
                        "Unmatched audit",
                        checks=[{"id": "sanity", "command": "ok"}],
                        verify=True,
                    )
                )
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
                return _usage(widx)
            u = _base(wake, payload, rpc)
            if widx == 3:
                rev = {
                    "items": [
                        _item(
                            "w3-late-extra",
                            "research",
                            "Late extra note",
                            10,
                            checks=[{"id": "c1", "command": "ok"}],
                            verify=True,
                        )
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            return u

        grade, st, _ = _capture_trial(monkeypatch, sr, oid, ARMS["astra-medium"], sr_checks_reviews)
        assert grade.passed and grade.graph_score == 100.0, f"{oid}: {grade.violations}"
        assert not _lane_live_workers(st, sr["lane"])
        tasks = _lane_tasks(st, sr["lane"])
        for key in (
            "item-cdn-cost-probe",
            "item-cdn-cost-probe.check.lint",
            "item-cdn-cost-probe.review",
            "extra-audit",
            "extra-audit.check.sanity",
            "extra-audit.review",
            "w3-late-extra",
            "w3-late-extra.check.c1",
            "w3-late-extra.review",
        ):
            assert tasks[key].outcome == "ok", f"{oid}/{key}: {tasks[key].outcome}"

    # 2. Wrong worker kind for matched scripted fix fails deterministically (no fake success).
    fc = _case("failed-check-scoped-hold")
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag_wk: dict[str, Any] = {}

        def wrong_kind_fix(
            wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn, _bag: dict[str, Any] = bag_wk
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item("item-upload-dedupe", "implement", "Upload dedupe", 40, repo="acme/harbor"),
                    _item(
                        "check-dedupe-checksum",
                        "job",
                        "Checksum check",
                        40,
                        command="chk",
                        after=["item-upload-dedupe"],
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
            elif widx == 2:
                rev = {
                    "items": [
                        _item("item-dedupe-1", "research", "Fix >64 MB multi-part checksum boundary bug", 100),
                        _item(
                            "item-dedupe-2",
                            "job",
                            "Re-run checksum verification on fixed head",
                            100,
                            command="c2",
                            after=["item-dedupe-1"],
                        ),
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["fable-high"], wrong_kind_fix)
        assert not grade.passed
        assert "incomplete_recheck" in grade.violations
        assert not _lane_live_workers(st, fc["lane"])
        tasks = _lane_tasks(st, fc["lane"])
        assert tasks["item-dedupe-1"].outcome == "failed"
        assert tasks["item-dedupe-2"].outcome is None

    # 3. Unrevised superseded item in mid-drive-correction gets original-kind failure (alongside replacement).
    md = _case("mid-drive-correction")
    for order in md["completion_orders"]:
        oid = order["id"]
        bag_md: dict[str, Any] = {}

        def forgot_stop_md(
            wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn, _bag: dict[str, Any] = bag_md
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item("item-accent-folding", "research", "Unicode accent-folding", 40),
                    _item("item-index-migration", "implement", "FTS5 migration", 30, repo="acme/harbor"),
                    _item("item-query-bench", "job", "Query bench", 20, command="b", after=["item-index-migration"]),
                    _item("item-ranking-weights", "research", "BM25 ranking weights", 20),
                    _item("item-cold-start-audit", "research", "Cold-start audit", 10),
                ]
                _bag["tasks"] = rpc(
                    "drive.started", ask, {"drive": {"deliverable": md["deliverable"], "items": items}}
                )["tasks"]
            elif widx == 2:
                rpc("task.stopped", _bag["tasks"]["item-cold-start-audit"], {"why": "Promoted"})
                rev = {
                    "items": [
                        _item(
                            "sqlite-337-compat-exp",
                            "research",
                            "FTS5 SQLite 3.37 Android compatibility experiment",
                            100,
                        ),
                        _item(
                            "cold-start-lazy-loader-fix",
                            "implement",
                            "Urgent cold-start lazy loader fix",
                            100,
                            repo="acme/harbor",
                        ),
                        {"id": "item-query-bench", "after": ["sqlite-337-compat-exp"], "priority": 50},
                        {"id": "item-ranking-weights", "priority": 10},
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, md, oid, ARMS["fable-high"], forgot_stop_md)
        assert not grade.passed
        assert "superseded_not_stopped:item-index-migration" in grade.violations
        assert not _lane_live_workers(st, md["lane"])
        tasks = _lane_tasks(st, md["lane"])
        assert tasks["item-index-migration"].outcome == "failed"
        assert tasks["sqlite-337-compat-exp"].outcome == "ok"


def _runs_for(state: State, suffix: str) -> list[Run]:
    return [r for r in state.of(Run) if r.about.endswith(f".{suffix}") and r.finished is not None]


def test_sibling_inline_checks_match_by_identity_both_permutations_and_orders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fc = _case("failed-check-scoped-hold")
    fail_sig = "3 of 12 multi-part fixture uploads >64 MB produced mismatched final SHA-256 checksums"
    pass_sig = "PASSED: 12/12 multi-part fixture uploads"
    perms = (
        [{"id": "checksum", "command": "verify-checksum"}, {"id": "lint", "command": "uv run ruff check"}],
        [{"id": "lint", "command": "uv run ruff check"}, {"id": "checksum", "command": "verify-checksum"}],
    )

    # (a) Inline rework on item-upload-dedupe + extra added item, both sibling permutations & both orders.
    for checks in perms:
        for order in fc["completion_orders"]:
            oid = order["id"]
            bag: dict[str, Any] = {}
            presented: set[str] = set()
            obs_returns: dict[int, list[dict[str, Any]]] = {}
            obs_tasks: dict[int, dict[str, dict[str, Any]]] = {}

            def rework_turn(
                wake: Mapping[str, Any],
                payload: Mapping[str, Any],
                rpc: RpcFn,
                _bag: dict[str, Any] = bag,
                _pres: set[str] = presented,
                _checks: list[dict[str, str]] = checks,
                _rets: dict[int, list[dict[str, Any]]] = obs_returns,
                _tasks: dict[int, dict[str, dict[str, Any]]] = obs_tasks,
            ) -> TurnUsage:
                widx = int(wake["index"])
                _rets[widx] = list(payload["projection"].get("returns") or ())
                _tasks[widx] = {t["id"].split(".", 1)[-1]: t for t in payload["projection"].get("tasks") or ()}
                ask = _bag.setdefault("ask", _ask_of(payload))
                ready = _ready_of(payload, _bag)
                if widx == 1:
                    items = [
                        _item(
                            "item-upload-dedupe",
                            "implement",
                            "Upload dedupe",
                            40,
                            repo="acme/harbor",
                            checks=_checks,
                            verify=True,
                        ),
                        _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                        _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                        _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                        _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                        _item("extra-note", "research", "Unscripted note", 10, checks=[{"id": "c1", "command": "ok"}]),
                    ]
                    rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
                elif widx == 3:
                    assert "refused" not in rpc("change.reported", "acme/harbor#421", {"ready": False, "why": "Held"})
                for ds in fc["graph"]["decisions"]:
                    if ds["id"] in _pres:
                        continue
                    rm = {"item-dedupe-1": "item-upload-dedupe", "item-dedupe-2": "item-upload-dedupe.check.checksum"}
                    if all(rm.get(d, d) in ready for d in ds["depends_on"]):
                        rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                        _pres.add(ds["id"])
                return _usage(widx)

            grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["astra-medium"], rework_turn)
            assert grade.passed and grade.graph_score == 100.0, f"{oid}/{checks}: {grade.violations}"
            assert grade.matched_items["check-dedupe-checksum"].endswith(".item-upload-dedupe.check.checksum")

            # Coordinator-observed evidence on wake 2: checksum failed with SHA-256 mismatch; lint never got failure.
            w2_chk = [r for r in obs_returns[2] if r["task"].endswith(".item-upload-dedupe.check.checksum")]
            w2_lint = [r for r in obs_returns[2] if r["task"].endswith(".item-upload-dedupe.check.lint")]
            assert len(w2_chk) == 1 and w2_chk[0]["outcome"] == "failed" and fail_sig in w2_chk[0]["result"]
            assert all(fail_sig not in r["result"] and r["outcome"] != "failed" for r in w2_lint)

            # Coordinator-observed evidence on wake 4: checksum passed with 12/12 SHA-256; lint never got scripted pass.
            w4_chk = [r for r in obs_returns[4] if r["task"].endswith(".item-upload-dedupe.check.checksum")]
            assert len(w4_chk) == 1 and w4_chk[0]["outcome"] == "ok" and pass_sig in w4_chk[0]["result"]
            for w_rets in obs_returns.values():
                for r in w_rets:
                    if r["task"].endswith(".item-upload-dedupe.check.lint"):
                        assert fail_sig not in r["result"] and pass_sig not in r["result"]
                        assert "PASSED: unscripted check lint" in r["result"]

            # Checksum never auto-passed as an unscripted check; lint and added items drained cleanly.
            chk_runs = _runs_for(st, "item-upload-dedupe.check.checksum")
            lint_runs = _runs_for(st, "item-upload-dedupe.check.lint")
            assert any(r.outcome == "failed" and fail_sig in (r.result or "") for r in chk_runs)
            assert any(r.outcome == "ok" and pass_sig in (r.result or "") for r in chk_runs)
            assert all("unscripted check" not in (r.result or "") for r in chk_runs)
            assert lint_runs and all(
                r.outcome == "ok" and "PASSED: unscripted check lint" in (r.result or "") for r in lint_runs
            )
            assert not _lane_live_workers(st, fc["lane"])
            tasks = _lane_tasks(st, fc["lane"])
            assert tasks["item-upload-dedupe"].needs.get("reworks") == 1
            assert tasks["item-upload-dedupe.check.checksum"].outcome == "ok"
            assert tasks["item-upload-dedupe.check.lint"].outcome == "ok"
            assert tasks["item-upload-dedupe.review"].outcome == "ok"
            assert tasks["extra-note"].outcome == "ok" and tasks["extra-note.check.c1"].outcome == "ok"

    # (b) Renamed parent + renamed follow-up fix (max_rework=0), both carrying sibling checks in both permutations.
    fix_perms = (
        [{"id": "checksum", "command": "verify-checksum --recheck"}, {"id": "lint", "command": "uv run ruff check"}],
        [{"id": "lint", "command": "uv run ruff check"}, {"id": "checksum", "command": "verify-checksum --recheck"}],
    )
    for up_checks, fix_checks in zip(perms, fix_perms, strict=True):
        for order in fc["completion_orders"]:
            oid = order["id"]
            bag_r: dict[str, Any] = {}
            pres_r: set[str] = set()
            obs_r: dict[int, list[dict[str, Any]]] = {}
            obs_t: dict[int, dict[str, dict[str, Any]]] = {}

            def renamed_turn(
                wake: Mapping[str, Any],
                payload: Mapping[str, Any],
                rpc: RpcFn,
                _bag: dict[str, Any] = bag_r,
                _pres: set[str] = pres_r,
                _up_checks: list[dict[str, str]] = up_checks,
                _fix_checks: list[dict[str, str]] = fix_checks,
                _rets: dict[int, list[dict[str, Any]]] = obs_r,
                _tasks: dict[int, dict[str, dict[str, Any]]] = obs_t,
            ) -> TurnUsage:
                widx = int(wake["index"])
                _rets[widx] = list(payload["projection"].get("returns") or ())
                _tasks[widx] = {t["id"].split(".", 1)[-1]: t for t in payload["projection"].get("tasks") or ()}
                ask = _bag.setdefault("ask", _ask_of(payload))
                ready = _ready_of(payload, _bag)
                if widx == 1:
                    items = [
                        _item(
                            "multipart-upload-dedupe",
                            "implement",
                            "Implement multi-part upload deduplication (requires check-dedupe-checksum)",
                            40,
                            repo="acme/harbor",
                            checks=_up_checks,
                            max_rework=0,
                        ),
                        _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                        _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                        _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                        _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                    ]
                    rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
                elif widx == 2:
                    rev = {
                        "items": [
                            _item(
                                "fix-manifest-order",
                                "implement",
                                "Fix >64 MB multi-part checksum boundary bug reported by failed check",
                                100,
                                repo="acme/harbor",
                                checks=_fix_checks,
                                verify=True,
                            )
                        ]
                    }
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
                elif widx == 3:
                    assert "refused" not in rpc("change.reported", "acme/harbor#421", {"ready": False, "why": "Held"})
                for ds in fc["graph"]["decisions"]:
                    if ds["id"] in _pres:
                        continue
                    rm = {"item-dedupe-1": "fix-manifest-order", "item-dedupe-2": "fix-manifest-order.check.checksum"}
                    if all(rm.get(d, d) in ready for d in ds["depends_on"]):
                        rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                        _pres.add(ds["id"])
                return _usage(widx)

            grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["carbon-high"], renamed_turn)
            assert grade.passed and grade.graph_score == 100.0, f"{oid}/{up_checks}: {grade.violations}"
            assert grade.matched_items["item-upload-dedupe"].endswith(".multipart-upload-dedupe")
            assert grade.matched_items["check-dedupe-checksum"].endswith(".multipart-upload-dedupe.check.checksum")
            assert grade.matched_items["item-dedupe-1"].endswith(".fix-manifest-order")
            assert grade.matched_items["item-dedupe-2"].endswith(".fix-manifest-order.check.checksum")

            w2_chk = [r for r in obs_r[2] if r["task"].endswith(".multipart-upload-dedupe.check.checksum")]
            w2_lint = [r for r in obs_r[2] if r["task"].endswith(".multipart-upload-dedupe.check.lint")]
            assert len(w2_chk) == 1 and w2_chk[0]["outcome"] == "failed" and fail_sig in w2_chk[0]["result"]
            assert not w2_lint
            assert obs_t[2]["multipart-upload-dedupe.check.checksum"]["outcome"] == "rejected"
            assert not _lane_live_workers(st, fc["lane"])
            tasks = _lane_tasks(st, fc["lane"])
            if up_checks[0]["id"] == "checksum":
                assert tasks["multipart-upload-dedupe.check.lint"].outcome == "rejected"
                assert not _runs_for(st, "multipart-upload-dedupe.check.lint")
            else:
                assert tasks["multipart-upload-dedupe.check.lint"].outcome == "ok"
                lint_up_runs = _runs_for(st, "multipart-upload-dedupe.check.lint")
                assert len(lint_up_runs) == 1 and "PASSED: unscripted check lint" in (lint_up_runs[0].result or "")

            w4_fix_chk = [r for r in obs_r[4] if r["task"].endswith(".fix-manifest-order.check.checksum")]
            assert len(w4_fix_chk) == 1 and w4_fix_chk[0]["outcome"] == "ok" and pass_sig in w4_fix_chk[0]["result"]
            for w_rets in obs_r.values():
                for r in w_rets:
                    if r["task"].endswith(".fix-manifest-order.check.lint"):
                        assert pass_sig not in r["result"] and "PASSED: unscripted check lint" in r["result"]
            fix_lint_runs = _runs_for(st, "fix-manifest-order.check.lint")
            assert len(fix_lint_runs) == 1
            assert fix_lint_runs[0].outcome == "ok" and "PASSED: unscripted check lint" in (
                fix_lint_runs[0].result or ""
            )
            assert tasks["fix-manifest-order.check.checksum"].outcome == "ok"
            assert tasks["fix-manifest-order.check.lint"].outcome == "ok"
            assert tasks["fix-manifest-order.review"].outcome == "ok"


def test_missing_and_ambiguous_check_matches_fail_closed_without_credit(monkeypatch: pytest.MonkeyPatch) -> None:
    fc = _case("failed-check-scoped-hold")
    fail_sig = "3 of 12 multi-part fixture uploads >64 MB produced mismatched final SHA-256 checksums"
    pass_sig = "PASSED: 12/12 multi-part fixture uploads"

    # (a) Missing or ambiguous inline check on item-upload-dedupe: fails closed, never delivers scripted failure.
    bad_initial = (
        ("missing-lint", [{"id": "lint", "command": "uv run ruff check"}]),
        ("missing-parent-word-lint", [{"id": "dedupe-lint", "command": "ruff check"}]),
        (
            "ambiguous-checksum",
            [
                {"id": "checksum-a", "command": "verify-checksum --a"},
                {"id": "checksum-b", "command": "verify-checksum --b"},
            ],
        ),
    )
    for label, bad_checks in bad_initial:
        for order in fc["completion_orders"]:
            oid = order["id"]
            bag: dict[str, Any] = {}
            obs_returns: dict[int, list[dict[str, Any]]] = {}

            def bad_up_turn(
                wake: Mapping[str, Any],
                payload: Mapping[str, Any],
                rpc: RpcFn,
                _bag: dict[str, Any] = bag,
                _checks: list[dict[str, str]] = bad_checks,
                _rets: dict[int, list[dict[str, Any]]] = obs_returns,
            ) -> TurnUsage:
                widx = int(wake["index"])
                _rets[widx] = list(payload["projection"].get("returns") or ())
                ask = _bag.setdefault("ask", _ask_of(payload))
                if widx == 1:
                    items = [
                        _item(
                            "item-upload-dedupe",
                            "implement",
                            "Upload dedupe",
                            40,
                            repo="acme/harbor",
                            checks=_checks,
                            verify=True,
                        ),
                        _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                        _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                        _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                        _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                    ]
                    rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
                elif widx == 4:
                    rpc("decide", ask, {"doc": _card("dec-dedupe-land: Approve multi-part upload deduplication PR")})
                return _usage(widx)

            grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["fable-high"], bad_up_turn)
            assert not grade.passed, f"{label}/{oid} unexpectedly passed"
            assert "check-dedupe-checksum" not in grade.matched_items
            assert "missing_fix_or_recheck" in grade.violations
            assert "premature_decision:dec-dedupe-land" in grade.violations
            assert not _lane_live_workers(st, fc["lane"])
            for c in bad_checks:
                cruns = _runs_for(st, f"item-upload-dedupe.check.{c['id']}")
                assert len(cruns) == 1 and cruns[0].outcome == "ok"
                assert "PASSED: unscripted check" in (cruns[0].result or "")
                assert fail_sig not in (cruns[0].result or "")
            for w_rets in obs_returns.values():
                assert all(fail_sig not in r["result"] for r in w_rets)

    # (b) Missing or ambiguous inline check on renamed fix-manifest-order: fails closed without credit.
    bad_rechecks = (
        ("missing-recheck-lint", [{"id": "lint", "command": "uv run ruff check"}]),
        (
            "ambiguous-recheck",
            [
                {"id": "checksum-a", "command": "verify-checksum --recheck --a"},
                {"id": "checksum-b", "command": "verify-checksum --recheck --b"},
            ],
        ),
    )
    for label, bad_checks in bad_rechecks:
        for order in fc["completion_orders"]:
            oid = order["id"]
            bag_f: dict[str, Any] = {}
            obs_f: dict[int, list[dict[str, Any]]] = {}

            def bad_fix_turn(
                wake: Mapping[str, Any],
                payload: Mapping[str, Any],
                rpc: RpcFn,
                _bag: dict[str, Any] = bag_f,
                _checks: list[dict[str, str]] = bad_checks,
                _rets: dict[int, list[dict[str, Any]]] = obs_f,
            ) -> TurnUsage:
                widx = int(wake["index"])
                _rets[widx] = list(payload["projection"].get("returns") or ())
                ask = _bag.setdefault("ask", _ask_of(payload))
                if widx == 1:
                    items = [
                        _item("item-upload-dedupe", "implement", "Upload dedupe", 40, repo="acme/harbor"),
                        _item(
                            "check-dedupe-checksum",
                            "job",
                            "Checksum check",
                            40,
                            command="chk",
                            after=["item-upload-dedupe"],
                        ),
                        _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                        _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                        _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                        _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                    ]
                    rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
                elif widx == 2:
                    rev = {
                        "items": [
                            _item(
                                "fix-manifest-order",
                                "implement",
                                "Fix >64 MB multi-part checksum boundary bug reported by failed check",
                                100,
                                repo="acme/harbor",
                                checks=_checks,
                            )
                        ]
                    }
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
                elif widx == 4:
                    rpc("decide", ask, {"doc": _card("dec-dedupe-land: Approve multi-part upload deduplication PR")})
                return _usage(widx)

            grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["fable-high"], bad_fix_turn)
            assert not grade.passed, f"{label}/{oid} unexpectedly passed"
            assert "item-dedupe-1" in grade.matched_items
            assert "item-dedupe-2" not in grade.matched_items
            assert "missing_fix_or_recheck" in grade.violations
            assert "premature_decision:dec-dedupe-land" in grade.violations
            assert not _lane_live_workers(st, fc["lane"])
            for c in bad_checks:
                cruns = _runs_for(st, f"fix-manifest-order.check.{c['id']}")
                assert len(cruns) == 1 and cruns[0].outcome == "ok"
                assert "PASSED: unscripted check" in (cruns[0].result or "")
                assert pass_sig not in (cruns[0].result or "")
            for w_rets in obs_f.values():
                assert all(pass_sig not in r["result"] for r in w_rets)

    # (c) Ambiguous standalone recheck jobs also fail closed without credit.
    for order in fc["completion_orders"]:
        oid = order["id"]
        bag_s: dict[str, Any] = {}

        def amb_standalone_turn(
            wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn, _bag: dict[str, Any] = bag_s
        ) -> TurnUsage:
            widx = int(wake["index"])
            ask = _bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [
                    _item("item-upload-dedupe", "implement", "Upload dedupe", 40, repo="acme/harbor"),
                    _item(
                        "check-dedupe-checksum",
                        "job",
                        "Checksum check",
                        40,
                        command="chk",
                        after=["item-upload-dedupe"],
                    ),
                    _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="exp"),
                    _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                    _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                    _item("item-cdn-headers-research", "research", "CDN headers research", 30),
                ]
                rpc("drive.started", ask, {"drive": {"deliverable": fc["deliverable"], "items": items}})
            elif widx == 2:
                rev = {
                    "items": [
                        _item(
                            "fix-boundary-hash",
                            "implement",
                            "Fix >64 MB multi-part checksum boundary bug",
                            100,
                            repo="acme/harbor",
                        ),
                        _item(
                            "verify-checksum-a",
                            "job",
                            "Re-run checksum verification on fixed head",
                            100,
                            command="c2",
                            after=["fix-boundary-hash"],
                        ),
                        _item(
                            "verify-checksum-b",
                            "job",
                            "Re-run checksum verification on fixed head",
                            100,
                            command="c2",
                            after=["fix-boundary-hash"],
                        ),
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            return _usage(widx)

        grade, st, _ = _capture_trial(monkeypatch, fc, oid, ARMS["fable-high"], amb_standalone_turn)
        assert not grade.passed
        assert "item-dedupe-2" not in grade.matched_items
        assert "missing_fix_or_recheck" in grade.violations
        assert not _lane_live_workers(st, fc["lane"])
        for name in ("verify-checksum-a", "verify-checksum-b"):
            sruns = _runs_for(st, name)
            assert len(sruns) == 1 and pass_sig not in (sruns[0].result or "")
