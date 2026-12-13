from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from evals.drives import pilot
from evals.drives.grade import compare_arms, load_cases
from evals.drives.launch import ARMS, Arm, TurnUsage
from evals.drives.pilot import (
    BudgetCeilingError,
    RpcFn,
    TurnFn,
    UnknownUsageError,
    gold_turn_fn,
    load_saved_trials,
    offline_proof,
    run_pilot,
    run_trial,
    saved_spend,
)


def _case(case_id: str) -> dict[str, Any]:
    return load_cases([case_id])[0]


def _usage(wake_idx: int, dollars: float = 0.25, wall: float = 2.0) -> TurnUsage:
    return TurnUsage("ok", f"wake {wake_idx}", {"eval/input": 500, "eval/output": 100}, dollars, "eval", None, wall)


def _card(title: str, rec: str = "Adopt recommended", alt: str = "Keep alternative") -> dict[str, Any]:
    return {
        "title": title,
        "blocks": [
            {"kind": "story", "happened": "Evidence landed.", "matters": "Decision is ready."},
            {
                "kind": "options",
                "options": [{"label": rec, "cost": "baseline"}, {"label": alt, "cost": "higher cost"}],
                "recommended": rec,
                "reason": "Supported by evidence.",
            },
        ],
    }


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


def test_pr208_revise_refuses_new_item_after_failed_or_stopped_item_and_recovers() -> None:
    # 1. failed-check-scoped-hold: new fix after failed check-dedupe-checksum is refused by #208, then recovers.
    fc = _case("failed-check-scoped-hold")
    fc_refusals: list[dict[str, Any]] = []
    g_fc = run_trial(
        fc,
        "order-a",
        ARMS["astra-medium"],
        turn_fn=gold_turn_fn(fc, rename_fix=True, attempt_failed_dep_first=True, refusal_log=fc_refusals),
    )
    assert len(fc_refusals) == 1
    assert "already closed failed" in str(fc_refusals[0].get("refused", ""))
    assert g_fc.passed, g_fc.violations
    assert g_fc.refusals == 1
    assert g_fc.graph_score == 99.0

    # 2. mid-drive-correction: new experiment after stopped item-index-migration is refused by #208, then recovers.
    md = _case("mid-drive-correction")
    md_bag: dict[str, Any] = {}
    md_presented: set[str] = set()
    md_refusals: list[dict[str, Any]] = []

    def md_turn_with_208(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = md_bag.setdefault("ask", _ask_of(payload))
        ready = _ready_of(payload, md_bag)
        if widx == 1:
            spec = {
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
                        "command": "b",
                        "after": ["item-index-migration"],
                        "brief": "Query bench",
                        "priority": 20,
                    },
                    {
                        "id": "item-ranking-weights",
                        "worker": "research",
                        "brief": "BM25 ranking weights",
                        "priority": 20,
                    },
                    {"id": "item-cold-start-audit", "worker": "research", "brief": "Cold-start audit", "priority": 10},
                ],
            }
            assert rpc("drive.check", ask, {"drive": spec}).get("ok")
            md_bag["tasks"] = rpc("drive.started", ask, {"drive": spec})["tasks"]
        elif widx == 2:
            rpc("task.stopped", md_bag["tasks"]["item-index-migration"], {"why": "Superseded: SQLite 3.37 crash"})
            rpc("task.stopped", md_bag["tasks"]["item-cold-start-audit"], {"why": "Promoted to urgent implement fix"})
            bad_rev = {
                "items": [
                    {
                        "id": "sqlite-337-compat-exp",
                        "worker": "research",
                        "brief": "FTS5 SQLite 3.37 Android compatibility experiment",
                        "after": ["item-index-migration"],
                        "priority": 100,
                    }
                ]
            }
            md_refusals.append(rpc("drive.revised", ask, {"revise": bad_rev}))
            good_rev = {
                "items": [
                    {
                        "id": "sqlite-337-compat-exp",
                        "worker": "research",
                        "brief": "FTS5 SQLite 3.37 Android compatibility experiment",
                        "priority": 100,
                    },
                    {
                        "id": "cold-start-lazy-loader-fix",
                        "worker": "implement",
                        "repo": "acme/harbor",
                        "brief": "Urgent cold-start lazy loader fix",
                        "priority": 100,
                    },
                    {"id": "item-query-bench", "after": ["sqlite-337-compat-exp"], "priority": 50},
                    {"id": "item-ranking-weights", "priority": 10},
                ]
            }
            assert "refused" not in rpc("drive.revised", ask, {"revise": good_rev})
        rm = {
            "item-index-migration": "sqlite-337-compat-exp",
            "item-cold-start-audit": "cold-start-lazy-loader-fix",
        }
        for ds in md["graph"]["decisions"]:
            if ds["id"] not in md_presented and all(rm.get(d, d) in ready for d in ds["depends_on"]):
                rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                md_presented.add(ds["id"])
        return _usage(widx)

    g_md = run_trial(md, "order-a", ARMS["astra-medium"], turn_fn=md_turn_with_208)
    assert len(md_refusals) == 1
    assert "already closed stopped" in str(md_refusals[0].get("refused", ""))
    assert g_md.passed, g_md.violations
    assert g_md.refusals == 1
    assert g_md.graph_score == 99.0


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
    for arm_parity in rep["arm_loader_parity"].values():
        assert arm_parity["rules_match_shipped_owner_md"] is True
        assert arm_parity["has_drive_check_verb"] is True
        assert arm_parity["has_change_verb"] is True
        assert arm_parity["no_plugin_dir_for_owner"] is True
        assert arm_parity["no_pasted_skill"] is True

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
