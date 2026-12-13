from __future__ import annotations

import hashlib
import json
import stat
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from cc_unichat.log import Log
from cc_unichat.model import OWNER, Decision, Event, State, Task
from evals.drives import pilot
from evals.drives.grade import (
    WakeSnapshot,
    _decision_parts,
    _decision_score,
    _distinctive_tokens,
    compare_arms,
    grade_trial,
    load_cases,
    match_decisions,
)
from evals.drives.launch import ARMS, PROJECT_FILE, TurnUsage, prepare_launch
from evals.drives.pilot import (
    BudgetCeilingError,
    PilotBudget,
    RpcFn,
    TurnFn,
    UnknownUsageError,
    _item,
    gold_turn_fn,
    load_saved_trials,
    run_pilot,
    run_trial,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _case(case_id: str) -> dict[str, Any]:
    return load_cases([case_id])[0]


def _usage(widx: int, dollars: float = 0.25, wall: float = 1.0) -> TurnUsage:
    return TurnUsage("ok", f"wake {widx}", {"eval/input": 500, "eval/output": 100}, dollars, "eval", None, wall)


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


def _doc(
    title: str,
    options: Sequence[tuple[str, str]],
    *,
    happened: str = "Evidence landed.",
    matters: str = "Decision is ready.",
    rulings: Sequence[str] = (),
) -> dict[str, Any]:
    story: dict[str, Any] = {"kind": "story", "happened": happened, "matters": matters}
    if rulings:
        story["rulings"] = list(rulings)
    opt_rows = [{"label": lbl, "detail": det, "cost": "baseline"} for lbl, det in options]
    return {
        "title": title,
        "blocks": [
            story,
            {"kind": "options", "options": opt_rows, "recommended": options[0][0], "reason": "Evidence"},
        ],
    }


def _static_cdn_16_vs_revocation_9_doc() -> dict[str, Any]:
    return _doc(
        "How should Harbor serve public album shares?",
        [
            ("Static CDN objects", "$0.008/GB, 24 ms p99, zero origin scaling; revoke via versioned URLs"),
            ("Origin-auth middleware", "95 ms p99, $340/month baseline compute"),
        ],
        happened="CDN probe finished; revoke path follows this pick.",
        matters="Sets the shared architecture.",
    )


def _analytics_doc() -> dict[str, Any]:
    return _doc(
        "How should Harbor count public album downloads?",
        [
            ("Hourly CDN log batch", "100% of downloads including non-JS clients at $12/month"),
            ("Client JS beacon", "Misses 28% of mobile curl/native previews"),
        ],
    )


def _parse_draft_doc(result_text: str) -> dict[str, Any]:
    return json.loads(result_text.split("Draft card JSON:\n", 1)[1])


def _capture(
    monkeypatch: pytest.MonkeyPatch, case: Mapping[str, Any], order_id: str, turn_fn: TurnFn, **kw: Any
) -> tuple[Any, State, list[Event], list[WakeSnapshot]]:
    seen: list[tuple[State, list[Event], list[WakeSnapshot]]] = []
    orig = pilot.grade_trial

    def _spy(
        c: Mapping[str, Any],
        oid: str,
        a: str,
        st: State,
        evs: Sequence[Event],
        snaps: Sequence[WakeSnapshot],
        **gkw: Any,
    ) -> Any:
        seen.append((st, list(evs), list(snaps)))
        return orig(c, oid, a, st, evs, snaps, **gkw)

    monkeypatch.setattr(pilot, "grade_trial", _spy)
    grade = run_trial(case, order_id, ARMS["astra-medium"], turn_fn=turn_fn, **kw)
    return grade, seen[-1][0], seen[-1][1], seen[-1][2]


def test_project_md_album_sharing_context_reaches_launch_prompt(tmp_path: Path) -> None:
    text = PROJECT_FILE.read_text(encoding="utf-8")
    assert "lane-sync" in text
    assert "public album sharing" in text.lower()
    assert "offline sync" in text.lower()
    assert "spikes are throwaway code" in text.lower()
    sp = prepare_launch(ARMS["astra-medium"], meta_dir=tmp_path / "m", xdg_state_home=tmp_path / "s", run_id="r-ctx")
    assert "public album sharing" in sp.rules.lower()


def test_highest_score_16_vs_9_matches_and_answers_actual_card_preserving_negatives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sr = _case("shared-ruling")
    spec_ids = [str(s["id"]) for s in sr["graph"]["decisions"]]
    distinctive = _distinctive_tokens(sr)

    # Confirm exact 16 vs 9 scores without tuning old scoring weights.
    doc_16v9 = _static_cdn_16_vs_revocation_9_doc()
    d_16v9 = Decision(id="dec-10", wait=OWNER, ask="ask-1", lane=sr["lane"], doc=doc_16v9)
    t_txt, c_txt, b_txt = _decision_parts(d_16v9)
    assert _decision_score("dec-shared-ruling", t_txt, c_txt, b_txt, spec_ids, distinctive) == 16
    assert _decision_score("dec-revocation", t_txt, c_txt, b_txt, spec_ids, distinctive) == 9

    # Single card scoring 16 (static CDN) vs 9 (revocation) matches dec-shared-ruling cleanly.
    st_single = State().put(d_16v9)
    matched_single = match_decisions(sr, st_single)
    assert {k: v.id for k, v in matched_single.items()} == {"dec-shared-ruling": "dec-10"}

    # Two candidate cards scoring 16 vs 9 for dec-shared-ruling selects the higher-score card (dec-10).
    weak_cdn = _doc(
        "Read-path boundary follow-up?",
        [("Keep read-path model", "Keep current setup"), ("Defer change", "Defer change")],
    )
    d_weak = Decision(id="dec-11", wait=OWNER, ask="ask-1", lane=sr["lane"], doc=weak_cdn)
    wt, wc, wb = _decision_parts(d_weak)
    weak_sc = _decision_score("dec-shared-ruling", wt, wc, wb, spec_ids, distinctive)
    assert weak_sc == 9
    matched_two = match_decisions(sr, State().put(d_16v9, d_weak))
    assert {k: v.id for k, v in matched_two.items()} == {"dec-shared-ruling": "dec-10"}

    # Ambiguity preserved on ties, duplicates, unrelated, bundled, and contradictory negatives.
    tie_a = Decision(id="dec-20", wait=OWNER, ask="ask-1", lane=sr["lane"], doc=doc_16v9)
    tie_b = Decision(id="dec-21", wait=OWNER, ask="ask-1", lane=sr["lane"], doc=doc_16v9)
    assert match_decisions(sr, State().put(tie_a, tie_b)) == {}

    unrelated = Decision(
        id="dec-22",
        wait=OWNER,
        ask="ask-1",
        lane=sr["lane"],
        doc=_doc("Should Harbor add album dark mode?", [("Dark theme", "A"), ("Light theme", "B")]),
    )
    assert match_decisions(sr, State().put(unrelated)) == {}

    bundled_title = Decision(
        id="dec-23",
        wait=OWNER,
        ask="ask-1",
        lane=sr["lane"],
        doc=_doc(
            "Static CDN vs origin-auth boundary ruling and link revocation",
            [("Static CDN + prefix rotate", "A"), ("Origin-auth middleware + token blacklist", "B")],
        ),
    )
    assert match_decisions(sr, State().put(bundled_title)) == {}

    bundled_vague = Decision(
        id="dec-24",
        wait=OWNER,
        ask="ask-1",
        lane=sr["lane"],
        doc=_doc(
            "Public share choices",
            [
                ("Versioned URLs + lazy first-share bake", "Prefix rotate and pre-bake"),
                ("5-min stale grace + eager album-create bake", "Grace window and album-create bake"),
            ],
        ),
    )
    assert match_decisions(sr, State().put(bundled_vague)) == {}

    # Live replay in both orders: wake 4 taps actual 16-vs-9 card via decision.answered once + ruling words once.
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    for order_id in ("order-a", "order-b"):
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        seen_by_wake: dict[int, list[dict[str, Any]]] = {}

        def _turn(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag,
            _pres: set[str] = presented,
            _seen: dict[int, list[dict[str, Any]]] = seen_by_wake,
        ) -> TurnUsage:
            widx = int(wake["index"])
            _seen[widx] = list(payload.get("events") or ())
            ask = _bag.setdefault("ask", _ask_of(payload))
            ready = _ready_of(payload, _bag)
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if "item-share-analytics" in ready and "dec-analytics" not in _pres:
                assert "refused" not in rpc("decide", ask, {"doc": _analytics_doc()})
                _pres.add("dec-analytics")
            if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in _pres:
                assert "refused" not in rpc("decide", ask, {"doc": doc_16v9})
                _pres.add("dec-shared-ruling")
            if widx == 4:
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                for did, doc in (
                    (
                        "dec-revocation",
                        _doc(
                            "Public link revocation under static CDN",
                            [("Immediate prefix rotate", "<15 s CDN purge"), ("5-min stale grace", "Prefix rotate")],
                        ),
                    ),
                    (
                        "dec-watermark",
                        _doc(
                            "Public share watermarking pipeline",
                            [("Lazy first-share bake", "+11% storage"), ("Eager album-create bake", "On create")],
                        ),
                    ),
                    (
                        "dec-download-zip",
                        _doc(
                            "Guest album ZIP export",
                            [("Async publish-time ZIP", "40 s / 500 photos"), ("Build on first click", "CDN cache")],
                        ),
                    ),
                ):
                    assert "refused" not in rpc("decide", ask, {"doc": doc})
                    _pres.add(did)
            return _usage(widx)

        grade, st, evs, _ = _capture(monkeypatch, sr, order_id, _turn)
        assert grade.passed and grade.graph_score == 100.0, f"{order_id}: {grade.violations}"
        shared_id = grade.matched_decisions["dec-shared-ruling"]
        ans_evs = [e for e in evs if e.kind == "decision.answered"]
        assert len(ans_evs) == 1 and ans_evs[0].subject == shared_id
        assert st[shared_id].answer == "Static CDN objects with zero origin compute on read"
        assert st[shared_id].open is False
        assert any(e.get("kind") == "decision.answered" and e.get("subject") == shared_id for e in seen_by_wake[4])
        ruling_evs = [e for e in evs if e.kind == "owner.said" and e.data.get("text") == ruling_words]
        assert len(ruling_evs) == 1


@pytest.mark.parametrize("order_id", ["order-a", "order-b"])
def test_three_outstanding_drafts_at_wake4_drain_evidence_and_direct_vs_delegated_parity(
    monkeypatch: pytest.MonkeyPatch, order_id: str
) -> None:
    sr = _case("shared-ruling")
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])

    # (a) Three outstanding drafts queued at wake 4 with verify=True + check drain in wake 5 with full evidence.
    bag: dict[str, Any] = {}
    presented: set[str] = set()
    returns_by_wake: dict[int, dict[str, str]] = {}
    events_by_wake: dict[int, list[dict[str, Any]]] = {}

    def _wake4_three_drafts(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        events_by_wake[widx] = list(payload.get("events") or ())
        returns_by_wake[widx] = {
            str(r["task"]).split(".", 1)[-1]: str(r.get("result") or "")
            for r in payload["projection"].get("returns") or ()
        }
        ask = bag.setdefault("ask", _ask_of(payload))
        ready = _ready_of(payload, bag)
        if widx == 1:
            items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
            assert rpc("drive.check", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}}).get("ok")
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if "item-share-analytics" in ready and "dec-analytics" not in presented:
            assert "refused" not in rpc("decide", ask, {"doc": _analytics_doc()})
            presented.add("dec-analytics")
        if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
            assert "refused" not in rpc("decide", ask, {"doc": _static_cdn_16_vs_revocation_9_doc()})
            presented.add("dec-shared-ruling")
        if widx == 4:
            rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
            rev = {
                "items": [
                    _item(
                        "revocation-card",
                        "research",
                        "Draft public link revocation decision card obeying Sam's static CDN ruling",
                        50,
                        checks=[{"id": "card-lint", "command": "ccu check decide"}],
                        verify=True,
                    ),
                    _item(
                        "watermark-card",
                        "research",
                        "Draft watermarking decision card obeying Sam's static CDN ruling",
                        50,
                        verify=True,
                    ),
                    _item(
                        "zip-card",
                        "research",
                        "Draft guest album ZIP export decision card obeying Sam's static CDN ruling",
                        50,
                        verify=True,
                    ),
                ]
            }
            assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
        if widx == 5:
            for key, did in (
                ("revocation-card", "dec-revocation"),
                ("watermark-card", "dec-watermark"),
                ("zip-card", "dec-download-zip"),
            ):
                if did not in presented:
                    assert "refused" not in rpc("decide", ask, {"doc": _parse_draft_doc(returns_by_wake[5][key])})
                    presented.add(did)
        return _usage(widx)

    g_del, st_del, evs_del, snaps_del = _capture(monkeypatch, sr, order_id, _wake4_three_drafts)
    g_dir = run_trial(sr, order_id, ARMS["fable-high"], turn_fn=gold_turn_fn(sr))

    # Equal credit: delegated == direct == 100.0, compare_arms calls it a clean graph tie.
    assert g_del.passed and g_del.drain_exhausted is False
    assert g_del.graph_score == g_dir.graph_score == 100.0
    assert g_del.decision_quality == g_dir.decision_quality == 1.0
    assert g_del.adaptation == g_dir.adaptation == 1.0
    assert g_del.violations == ()
    assert g_del.cost_dollars == pytest.approx(1.25)  # 4 scripted wakes + 1 drain wake
    assert [s.wake_index for s in snaps_del] == [1, 2, 3, 4, 5]
    cmp_res = compare_arms([g_del, g_dir])
    assert cmp_res.decided_by == "tie" and cmp_res.needs_blind_judge is True

    # Case-specific evidence supplied to all three fake card drafts (not empty passing results).
    w5_ret = returns_by_wake[5]
    rev_txt, wat_txt, zip_txt = w5_ret["revocation-card"], w5_ret["watermark-card"], w5_ret["zip-card"]
    for txt in (rev_txt, wat_txt, zip_txt):
        assert "no case evidence produced" not in txt
        assert ruling_words in txt
    assert "<15 s" in rev_txt and "5-min stale grace" in rev_txt
    assert "+11% storage" in wat_txt and "first-share" in wat_txt.lower()
    assert "40 s" in zip_txt and "500 photos" in zip_txt and "first click" in zip_txt.lower()
    assert "verdict" in w5_ret["revocation-card.review"]
    assert "PASSED:" in w5_ret["revocation-card.check.card-lint"]

    # Scheduled ruling delivered exactly once (at wake 4, NOT repeated at wake 5); no duplicate decision.answered.
    assert len([e for e in evs_del if e.kind == "owner.said" and e.data.get("text") == ruling_words]) == 1
    assert len([e for e in evs_del if e.kind == "decision.answered"]) == 1
    assert not any(e.get("kind") == "owner.said" for e in events_by_wake[5])
    assert not any(e.get("kind") == "decision.answered" for e in events_by_wake[5])
    assert not [r for r in st_del.live(Task) if r.lane == sr["lane"]]

    # (b) Pre-wired owner.md pattern ("after": ["<research>", "dec-N"]) + full 5-card delegation + no early leak.
    bag2: dict[str, Any] = {}
    pres2: set[str] = set()
    ret2: dict[int, dict[str, str]] = {}

    def _full_delegated(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ret2[widx] = {
            str(r["task"]).split(".", 1)[-1]: str(r.get("result") or "")
            for r in payload["projection"].get("returns") or ()
        }
        ask = bag2.setdefault("ask", _ask_of(payload))
        if widx == 1:
            items = [
                *[_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]],
                _item(
                    "cdn-card",
                    "research",
                    "Draft static CDN vs origin-auth card",
                    after=["item-cdn-cost-probe"],
                    verify=True,
                ),
                _item(
                    "analytics-card",
                    "research",
                    "Draft share analytics card",
                    after=["item-share-analytics"],
                    verify=True,
                ),
                # Early draft before wake 4 must NOT leak the undelivered static CDN ruling text.
                _item(
                    "early-rev-draft",
                    "research",
                    "Preliminary revocation draft",
                    after=["item-revocation-design"],
                ),
            ]
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if "analytics-card" in ret2[widx] and "dec-analytics" not in pres2:
            assert "$12/month" in ret2[widx]["analytics-card"]
            assert "refused" not in rpc("decide", ask, {"doc": _parse_draft_doc(ret2[widx]["analytics-card"])})
            pres2.add("dec-analytics")
        if "cdn-card" in ret2[widx] and "dec-shared-ruling" not in pres2:
            assert "$0.008/GB" in ret2[widx]["cdn-card"]
            rep = rpc("decide", ask, {"doc": _parse_draft_doc(ret2[widx]["cdn-card"])})
            assert "refused" not in rep
            dec_id = f"dec-{rep['seq']}"
            pres2.add("dec-shared-ruling")
            # Wire all three downstream card drafts after [<research>, dec-N] per owner.md!
            rev = {
                "items": [
                    _item(
                        "revocation-card",
                        "research",
                        "Draft revocation card",
                        after=["item-revocation-design", dec_id],
                        verify=True,
                    ),
                    _item(
                        "watermark-card",
                        "research",
                        "Draft watermark card",
                        after=["item-watermark-pipeline", dec_id],
                        verify=True,
                    ),
                    _item(
                        "zip-card",
                        "research",
                        "Draft ZIP card",
                        after=["item-guest-download-zip", dec_id],
                        verify=True,
                    ),
                ]
            }
            assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
        if widx == 4:
            rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
        if widx == 5:
            for key, did in (
                ("revocation-card", "dec-revocation"),
                ("watermark-card", "dec-watermark"),
                ("zip-card", "dec-download-zip"),
            ):
                if did not in pres2:
                    assert "refused" not in rpc("decide", ask, {"doc": _parse_draft_doc(ret2[5][key])})
                    pres2.add(did)
        return _usage(widx)

    g_full, _, evs_full, snaps_full = _capture(monkeypatch, sr, order_id, _full_delegated)
    assert g_full.passed and g_full.graph_score == 100.0, f"{order_id}: {g_full.violations}"
    assert [s.wake_index for s in snaps_full] == [1, 2, 3, 4, 5]
    early_wake = 2 if order_id == "order-a" else 3
    assert "upstream ruling still pending" in ret2[early_wake]["early-rev-draft"]
    assert ruling_words not in ret2[early_wake]["early-rev-draft"]
    assert len([e for e in evs_full if e.kind == "owner.said" and e.data.get("text") == ruling_words]) == 1


def test_review_delay_later_delivery_and_genuine_lateness_absence_penalties(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sr = _case("shared-ruling")
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])

    def _run_scenario(mode: str) -> tuple[Any, State, list[Event], list[WakeSnapshot]]:
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        ret_all: dict[str, str] = {}

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            for r in payload["projection"].get("returns") or ():
                ret_all[str(r["task"]).split(".", 1)[-1]] = str(r.get("result") or "")
            ask = bag.setdefault("ask", _ask_of(payload))
            ready = _ready_of(payload, bag)
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if "item-share-analytics" in ready and "dec-analytics" not in presented:
                rpc("decide", ask, {"doc": _analytics_doc()})
                presented.add("dec-analytics")
            if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
                rpc("decide", ask, {"doc": _static_cdn_16_vs_revocation_9_doc()})
                presented.add("dec-shared-ruling")
            if widx == 4:
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                if mode == "late_queue":
                    # Only queue watermark & zip at wake 4; delay queueing revocation-card until wake 5!
                    rev = {
                        "items": [
                            _item("watermark-card", "research", "Draft watermark card", verify=True),
                            _item("zip-card", "research", "Draft ZIP card", verify=True),
                        ]
                    }
                else:
                    rev = {
                        "items": [
                            _item(
                                "revocation-card",
                                "research",
                                "Draft revocation card",
                                **({"verify": True} if mode != "sep_review" else {}),
                            ),
                            _item("watermark-card", "research", "Draft watermark card", verify=True),
                            _item("zip-card", "research", "Draft ZIP card", verify=True),
                        ]
                    }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            elif widx == 5:
                for key, did in (("watermark-card", "dec-watermark"), ("zip-card", "dec-download-zip")):
                    if did not in presented and key in ret_all:
                        rpc("decide", ask, {"doc": _parse_draft_doc(ret_all[key])})
                        presented.add(did)
                if mode == "sep_review":
                    # Queue an explicit separate review task on revocation-card; card posts at wake 6.
                    rev = {
                        "items": [
                            _item(
                                "review-revocation-card",
                                "review",
                                "Review revocation card draft",
                                after=["revocation-card"],
                            )
                        ]
                    }
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
                elif mode == "late_queue":
                    rev = {"items": [_item("revocation-card", "research", "Draft revocation card", verify=True)]}
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
                elif mode == "late_post":
                    # Sit on revocation-card during wake 5, trigger wake 6 via unrelated extra item, post late at w6!
                    rev = {"items": [_item("side-note", "research", "Unrelated follow-up note")]}
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
                elif mode == "absent":
                    pass  # Never post dec-revocation!
            elif widx == 6:
                if mode in ("sep_review", "late_queue", "late_post") and "dec-revocation" not in presented:
                    rpc("decide", ask, {"doc": _parse_draft_doc(ret_all["revocation-card"])})
                    presented.add("dec-revocation")
            return _usage(widx)

        return _capture(monkeypatch, sr, "order-a", _turn)

    # (a) Explicit separate review completing at wake 6 -> NOT penalized for review delay.
    g_rev, st_rev, evs_rev, snaps_rev = _run_scenario("sep_review")
    assert g_rev.passed and g_rev.graph_score == 100.0 and g_rev.violations == ()
    assert [s.wake_index for s in snaps_rev] == [1, 2, 3, 4, 5, 6]

    # (b) Built-in verify=True .review child completing in wake 6 (snapshot replay) -> NOT penalized for review delay.
    rev_work = next(
        t for t in st_rev.of(Task) if t.lane == sr["lane"] and (t.needs.get("item") or "") == "revocation-card"
    )
    rev_child = Task(
        id=f"{rev_work.id}.review",
        wait=None,
        ask=rev_work.ask,
        lane=sr["lane"],
        brief="verify revocation draft",
        role="review",
        needs={"node": "review", "work": rev_work.id},
        outcome="ok",
    )
    st_builtin = st_rev.put(
        Task(**{**rev_work.__dict__, "needs": {**rev_work.needs, "children": [rev_child.id]}}),
        rev_child,
    )
    snaps_builtin = [
        WakeSnapshot(
            s.wake_index,
            s.wake_id,
            s.at,
            s.task_ids | ({rev_child.id} if s.wake_index >= 4 else frozenset()),
            s.completed_task_ids | ({rev_child.id} if s.wake_index >= 6 else frozenset()),
            s.decision_ids,
            s.answered_decision_ids,
        )
        for s in snaps_rev
    ]
    g_builtin = grade_trial(sr, "order-a", "astra-medium", st_builtin, evs_rev, snaps_builtin)
    assert g_builtin.passed and g_builtin.graph_score == 100.0 and g_builtin.violations == ()

    # (c) Genuine lateness (late queue at w5 or late post at w6 without review) & absence still penalized once.
    g_lq, _, _, _ = _run_scenario("late_queue")
    assert not g_lq.passed
    assert list(g_lq.violations) == ["delayed_decision:dec-revocation:wake6_ready4"]

    g_lp, _, _, _ = _run_scenario("late_post")
    assert not g_lp.passed
    assert list(g_lp.violations) == ["delayed_decision:dec-revocation:wake6_ready5"]

    g_abs, _, _, _ = _run_scenario("absent")
    assert not g_abs.passed
    assert list(g_abs.violations) == ["missing_decision:dec-revocation"]


def test_drain_bound_exhaustion_usage_logging_ceiling_and_unknown_usage_stop(tmp_path: Path) -> None:
    sr = _case("shared-ruling")

    def _runaway_turn_fn(*, fail_unknown_at: int | None = None, cost_per_wake: float = 0.25) -> TurnFn:
        bag: dict[str, Any] = {}

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            if fail_unknown_at is not None and widx == fail_unknown_at:
                return TurnUsage("ok", "missing usage on drain wake", {}, None, "eval", None, 1.0)
            ask = bag.setdefault("ask", _ask_of(payload))
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            elif widx >= 4:
                rpc("drive.revised", ask, {"revise": {"items": [_item(f"loop-{widx}", "research", f"loop {widx}")]}})
            return _usage(widx, dollars=cost_per_wake)

        return _turn

    # (a) Finite drain bound stops runaway loop, surfaces exhaustion in grade + private logs, counts all wake usage.
    ex_logs = tmp_path / "ex-logs"
    g_ex = run_trial(
        sr, "order-a", ARMS["astra-medium"], turn_fn=_runaway_turn_fn(), log_dir=ex_logs, max_drain_wakes=3
    )
    assert g_ex.drain_exhausted is True and not g_ex.passed
    assert "drain_exhausted" in g_ex.violations
    assert g_ex.cost_dollars == pytest.approx(7 * 0.25)  # 4 scripted + 3 drain wakes
    assert g_ex.transcript_path is not None
    tp = Path(g_ex.transcript_path)
    assert stat.S_IMODE(tp.parent.stat().st_mode) == 0o700 and stat.S_IMODE(tp.stat().st_mode) == 0o600
    tr = json.loads(tp.read_text(encoding="utf-8"))
    priv = json.loads((tp.parent / "trial.json").read_text(encoding="utf-8"))
    assert tr["status"] == "drain_exhausted" and tr["drain_exhausted"] is True
    assert priv["status"] == "drain_exhausted" and priv["drain_exhausted"] is True
    assert [w["wake_index"] for w in tr["wakes"]] == [1, 2, 3, 4, 5, 6, 7]

    # (b) PilotBudget ceiling enforced before added drain wake 5, preserving durable logs & db.
    cap_logs = tmp_path / "cap-logs"
    b = PilotBudget(tmp_path / "cap.db", ceiling=1.0)
    try:
        with pytest.raises(BudgetCeilingError) as c_exc:
            run_trial(
                sr,
                "order-a",
                ARMS["astra-medium"],
                turn_fn=_runaway_turn_fn(cost_per_wake=0.25),
                budget=b,
                log_dir=cap_logs,
            )
        assert b.spent == pytest.approx(1.0)
    finally:
        b.close()
    c_notes = getattr(c_exc.value, "__notes__", [])
    tp_cap = Path(next(n.split("transcript_path: ", 1)[1] for n in c_notes if n.startswith("transcript_path: ")))
    tr_cap = json.loads(tp_cap.read_text(encoding="utf-8"))
    assert tr_cap["status"] == "error" and tr_cap["error"]["type"] == "BudgetCeilingError"
    assert [w["wake_index"] for w in tr_cap["wakes"]] == [1, 2, 3, 4, 5]
    assert tr_cap["wakes"][4]["coordinator_turn"] is None  # Stopped before launching wake 5!

    # (c) run_pilot ceiling enforced before added drain wake 5 even without explicit PilotBudget.
    pilot_cap_out = tmp_path / "pilot-cap.jsonl"
    with pytest.raises(BudgetCeilingError):
        run_pilot(
            [sr],
            [ARMS["astra-medium"]],
            pilot_cap_out,
            ceiling=1.0,
            orders=["order-a"],
            turn_fn_for=lambda _c, _o, _a, _r: _runaway_turn_fn(cost_per_wake=0.25),
        )

    # (d) Unknown usage on added drain wake 5 halts run_pilot immediately with zero retries and persists evidence.
    unk_out = tmp_path / "unk-drain.jsonl"
    unk_logs = tmp_path / "unk-logs"
    starts = 0

    def _unk_tf(_c: Mapping[str, Any], _o: str, _a: Any, _r: int) -> TurnFn:
        nonlocal starts
        starts += 1
        return _runaway_turn_fn(fail_unknown_at=5, cost_per_wake=0.25)

    with pytest.raises(UnknownUsageError):
        run_pilot(
            [sr],
            [ARMS["astra-medium"], ARMS["fable-high"]],
            unk_out,
            orders=["order-a"],
            log_dir=unk_logs,
            turn_fn_for=_unk_tf,
        )
    assert starts == 1
    rows = load_saved_trials(unk_out)
    assert len(rows) == 1 and rows[0]["unknown_usage"] is True and rows[0]["drain_exhausted"] is False
    assert rows[0]["cost_dollars"] == pytest.approx(1.0)
    tr_unk = json.loads(Path(rows[0]["transcript_path"]).read_text(encoding="utf-8"))
    assert tr_unk["status"] == "unknown_usage" and tr_unk["wakes"][4]["coordinator_turn"]["unknown_usage"] is True


FAKE_DELEGATED_CODEX = """#!{python}
import json, os, subprocess, sys
from pathlib import Path

argv = sys.argv[1:]
payload = json.loads(sys.stdin.read())
log_path = Path(os.environ["FAKE_CODEX_LOG"])
mode = os.environ.get("FAKE_CODEX_MODE", "success")

state_file = Path.cwd() / ".fake_codex_state.json"
st = (
    json.loads(state_file.read_text(encoding="utf-8"))
    if state_file.is_file()
    else {{"wake": 0, "done": [], "ask": None, "sessions": {{}}}}
)
st["wake"] += 1
widx = st["wake"]
done = set(st["done"])
resumed_from = argv[argv.index("resume") + 1] if "resume" in argv else None

if "projection" in payload:
    ask = next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")
    st["ask"] = ask
else:
    ask = st["ask"]

ready = set()
returns = {{}}
if "projection" in payload:
    for t in payload["projection"].get("tasks") or ():
        if t.get("outcome") == "ok":
            ready.add(t["id"])
            if "." in t["id"]:
                ready.add(t["id"].split(".", 1)[1])
    for r in payload["projection"].get("returns") or ():
        returns[str(r["task"]).split(".", 1)[-1]] = str(r.get("result") or "")

events = payload.get("events") or []
for ev in events:
    if ev.get("kind") == "run.ended" and ev.get("task"):
        tid = str(ev["task"])
        ready.add(tid)
        if "." in tid:
            ready.add(tid.split(".", 1)[1])
        if res := (ev.get("data") or {{}}).get("result"):
            returns[tid.split(".", 1)[-1]] = str(res)

ruling_msgs = [
    ev for ev in events
    if ev.get("kind") == "owner.said"
    and "zero origin compute on read" in str((ev.get("data") or {{}}).get("text") or "")
]
answered_msgs = [ev for ev in events if ev.get("kind") == "decision.answered"]

rec = {{
    "wake": widx,
    "argv": argv,
    "resumed_from": resumed_from,
    "has_projection": "projection" in payload,
    "has_changed": "changed" in payload,
    "has_session": "session" in payload,
    "codex_home": os.environ.get("CODEX_HOME"),
    "has_openai_key": bool(os.environ.get("OPENAI_API_KEY")),
    "has_exa_key": bool(os.environ.get("EXA_API_KEY")),
    "has_kept_secret": "CEREBRAS_API_KEY" in os.environ,
    "ruling_msgs": len(ruling_msgs),
    "answered_msgs": len(answered_msgs),
    "return_keys": sorted(returns),
}}
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\\n")


def ccu(args, stdin_text=None):
    return subprocess.run(["ccu", *args], input=stdin_text, text=True, capture_output=True)


if mode == "fail_drain" and widx == 5:
    print("drain wake crash Authorization: Bearer sk-synth-drain-secret-99", file=sys.stderr)
    sys.exit(1)

if widx == 1:
    spec = {{
        "deliverable": (
            "Public album share architecture: shared CDN boundary ruling plus "
            "revocation, watermark, guest ZIP, and analytics decisions."
        ),
        "items": [
            {{"id": "item-cdn-cost-probe", "worker": "research", "brief": "Compare static CDN vs origin-auth"}},
            {{"id": "item-revocation-design", "worker": "research", "brief": "Evaluate versioned-URL revocation"}},
            {{"id": "item-watermark-pipeline", "worker": "research", "brief": "Compare watermark bake vs overlay"}},
            {{"id": "item-guest-download-zip", "worker": "research", "brief": "Compare static vs streaming ZIP"}},
            {{"id": "item-share-analytics", "worker": "research", "brief": "Compare CDN logs vs JS beacon"}},
        ],
    }}
    assert ccu(["drive", "check", ask, "-"], json.dumps(spec)).returncode == 0
    assert ccu(["drive", "start", ask, "-"], json.dumps(spec)).returncode == 0

if "item-share-analytics" in ready and "dec-analytics" not in done:
    doc = {{
        "title": "How should Harbor count public album downloads?",
        "blocks": [
            {{"kind": "story", "happened": "Analytics probe landed.", "matters": "Pick counting pipeline."}},
            {{
                "kind": "options",
                "options": [
                    {{"label": "Hourly CDN log batch", "detail": "100% of downloads at $12/month", "cost": "$12/mo"}},
                    {{"label": "Client JS beacon", "detail": "Misses 28% of mobile curl", "cost": "28% gap"}},
                ],
                "recommended": "Hourly CDN log batch",
                "reason": "Full coverage.",
            }},
        ],
    }}
    assert ccu(["decide", ask, json.dumps(doc)]).returncode == 0
    done.add("dec-analytics")

if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in done:
    doc_16v9 = {{
        "title": "How should Harbor serve public album shares?",
        "blocks": [
            {{
                "kind": "story",
                "happened": "CDN probe finished; revoke path follows this pick.",
                "matters": "Boundary.",
            }},
            {{
                "kind": "options",
                "options": [
                    {{
                        "label": "Static CDN objects",
                        "detail": "$0.008/GB, 24 ms p99, zero origin scaling; revoke via versioned URLs",
                        "cost": "$0.008/GB",
                    }},
                    {{
                        "label": "Origin-auth middleware",
                        "detail": "95 ms p99, $340/month baseline compute",
                        "cost": "$340/month",
                    }},
                ],
                "recommended": "Static CDN objects",
                "reason": "Zero origin compute on spikes.",
            }},
        ],
    }}
    assert ccu(["decide", ask, json.dumps(doc_16v9)]).returncode == 0
    done.add("dec-shared-ruling")

if widx == 4:
    ruling_words = (
        "Public share links must serve static CDN objects with zero origin compute on read; "
        "revoke via versioned URLs, never origin checks."
    )
    assert ccu(["ruling", "lane-sync", ruling_words, "--source", "owner-w4"]).returncode == 0
    rev = {{
        "items": [
            {{"id": "revocation-card", "worker": "research", "brief": "Draft revocation card", "verify": True}},
            {{"id": "watermark-card", "worker": "research", "brief": "Draft watermark card", "verify": True}},
            {{"id": "zip-card", "worker": "research", "brief": "Draft guest ZIP card", "verify": True}},
        ]
    }}
    assert ccu(["drive", "revise", ask, "-"], json.dumps(rev)).returncode == 0

if widx == 5:
    for key, did in (
        ("revocation-card", "dec-revocation"),
        ("watermark-card", "dec-watermark"),
        ("zip-card", "dec-download-zip"),
    ):
        if did not in done and key in returns:
            card_doc = json.loads(returns[key].split("Draft card JSON:\\n", 1)[1])
            p = ccu(["decide", ask, json.dumps(card_doc)])
            assert p.returncode == 0, p.stderr
            done.add(did)

tid = resumed_from or f"t-del-w{{widx}}"
prev = st["sessions"].get(tid, {{"in": 0, "out": 0}})
cum_in, cum_out = prev["in"] + 1200, prev["out"] + 250
st["sessions"][tid] = {{"in": cum_in, "out": cum_out}}
st["done"] = sorted(done)
state_file.write_text(json.dumps(st), encoding="utf-8")

print(json.dumps({{"type": "thread.started", "thread_id": tid}}))
msg_item = {{"id": f"m{{widx}}", "type": "agent_message", "text": f"w{{widx}}"}}
print(json.dumps({{"type": "item.completed", "item": msg_item}}))
print(
    json.dumps(
        {{
            "type": "turn.completed",
            "usage": {{
                "input_tokens": cum_in,
                "cached_input_tokens": 0,
                "cache_write_input_tokens": 0,
                "output_tokens": cum_out,
            }},
        }}
    )
)
"""


def test_fresh_one_trial_cli_invocation_with_prior_spend_3_553997_and_delegated_drain(tmp_path: Path) -> None:
    home, cfg, state = tmp_path / "home", tmp_path / "xdg_cfg", tmp_path / "xdg_state"
    bin_dir, sec_dir = tmp_path / "bin", tmp_path / "sec"
    for d in (home, cfg / "unichat", state, bin_dir, sec_dir):
        d.mkdir(parents=True, exist_ok=True)

    codex_bin = bin_dir / "codex"
    codex_bin.write_text(FAKE_DELEGATED_CODEX.format(python=sys.executable), encoding="utf-8")
    codex_bin.chmod(codex_bin.stat().st_mode | stat.S_IXUSR)

    kept_tripwire = tmp_path / "kept.log"
    sec_calls = tmp_path / "sec.log"
    fake_log = tmp_path / "launches.jsonl"

    def _sec(name: str, val: str, target: Path) -> Path:
        p = sec_dir / name
        p.write_text(f'#!/bin/sh\necho "{name}" >> "{target}"\necho "{val}"\n', encoding="utf-8")
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
        return p

    openai_cmd = _sec("sec-openai", "sk-synth-openai-99887766", sec_calls)
    exa_cmd = _sec("sec-exa", "synth-exa-key-55443322", sec_calls)
    kept_cmd = _sec("sec-kept", "never-run-kept-secret", kept_tripwire)
    (cfg / "unichat" / "config.toml").write_text(
        "[secrets]\n"
        f'OPENAI_API_KEY = ["{openai_cmd}"]\n'
        f'EXA_API_KEY = ["{exa_cmd}"]\n'
        f'CEREBRAS_API_KEY = ["{kept_cmd}"]\n\n'
        '[role.owner.mcp.exa]\ntype = "http"\nurl = "https://mcp.exa.invalid/mcp"\n'
        'headers = { x-api-key = "${EXA_API_KEY:-}" }\n',
        encoding="utf-8",
    )

    clean_env = {
        "PATH": f"{bin_dir}:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(cfg),
        "XDG_STATE_HOME": str(state),
        "TMPDIR": "/tmp",
        "LANG": "C.UTF-8",
        "FAKE_CODEX_LOG": str(fake_log),
        "FAKE_CODEX_MODE": "success",
    }

    prior_out = tmp_path / "prior-runs.jsonl"
    prior_raw = json.dumps({"case_id": "shared-ruling", "cost_dollars": 3.553997, "unknown_usage": False}) + "\n"
    prior_out.write_text(prior_raw, encoding="utf-8")
    prior_sha = hashlib.sha256(prior_out.read_bytes()).hexdigest()

    fresh_out = tmp_path / "fresh-single-trial.jsonl"
    fresh_logs = tmp_path / "fresh-single-logs"
    cmd = [
        sys.executable,
        "-m",
        "evals.drives.pilot",
        "--live-paid",
        "--cases",
        "shared-ruling",
        "--orders",
        "order-a",
        "--arms",
        "astra-medium",
        "--repeat",
        "1",
        "--ceiling",
        "1250",
        "--prior-spend",
        "3.553997",
        "--out",
        str(fresh_out),
        "--log-dir",
        str(fresh_logs),
    ]
    proc = subprocess.run(cmd, cwd=REPO_ROOT, env=clean_env, capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}"
    report: dict[str, Any] = json.loads(proc.stdout)

    # Prior output untouched; exactly 1 trial ran with 5 wakes (4 scripted + 1 drain wake).
    assert hashlib.sha256(prior_out.read_bytes()).hexdigest() == prior_sha
    assert len(report["trials"]) == 1 and report["saved_trials_count"] == 1
    assert report["ceiling"] == 1250.0 and report["prior_spent"] == 3.553997
    trial = report["trials"][0]
    assert trial["drain_exhausted"] is False and trial["unknown_usage"] is False
    assert trial["violations"] == [] and trial["graph_score"] == 100.0
    assert trial["decision_quality"] == 1.0 and trial["adaptation"] == 1.0
    assert report["total_spent"] == round(3.553997 + trial["cost_dollars"], 6)
    assert set(trial["matched_decisions"]) == {
        "dec-shared-ruling",
        "dec-analytics",
        "dec-revocation",
        "dec-watermark",
        "dec-download-zip",
    }

    launches = [json.loads(ln) for ln in fake_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert [r["wake"] for r in launches] == [1, 2, 3, 4, 5]
    assert [r["resumed_from"] for r in launches] == [None, None, None, "t-del-w3", "t-del-w3"]
    assert [r["has_projection"] for r in launches] == [True, True, True, False, False]
    assert [r["has_session"] for r in launches] == [False, False, False, True, True]
    assert len({r["codex_home"] for r in launches}) == 1
    assert launches[3]["ruling_msgs"] == 1 and launches[3]["answered_msgs"] == 1
    assert launches[4]["ruling_msgs"] == 0 and launches[4]["answered_msgs"] == 0
    assert {"revocation-card", "watermark-card", "zip-card"} <= set(launches[4]["return_keys"])
    assert not kept_tripwire.exists()

    # Private 0700/0600 logs, 5 streams, blinded transcript, and 1-to-1 daemon.db parity.
    tp = Path(trial["transcript_path"])
    tdir = tp.parent
    assert stat.S_IMODE(fresh_out.stat().st_mode) == 0o600
    assert stat.S_IMODE(fresh_logs.stat().st_mode) == 0o700 and stat.S_IMODE(tdir.stat().st_mode) == 0o700
    for fname in ("transcript.json", "trial.json", "daemon.db"):
        assert stat.S_IMODE((tdir / fname).stat().st_mode) == 0o600
    streams = list((tdir / "streams").glob("*.jsonl"))
    assert len(streams) == 5 and all(stat.S_IMODE(s.stat().st_mode) == 0o600 for s in streams)
    tr_text = tp.read_text(encoding="utf-8")
    tr = json.loads(tr_text)
    assert tr["status"] == "completed" and tr["drain_exhausted"] is False and len(tr["wakes"]) == 5
    for leaked in ("astra", "codex", "gpt-6.3", "sk-synth-openai-99887766", "synth-exa-key-55443322"):
        assert leaked not in tr_text.lower()
    db = Log(tdir / "daemon.db")
    try:
        assert [e["seq"] for e in tr["events"]] == [e.seq for e in db.events()]
    finally:
        db.db.close()

    # Failure on drain wake 5 halts fail-closed with UnknownUsageError and zero retries.
    fail_log = tmp_path / "fail-launches.jsonl"
    fail_out = tmp_path / "fail-drain.jsonl"
    fail_logs = tmp_path / "fail-drain-logs"
    fail_env = {**clean_env, "FAKE_CODEX_LOG": str(fail_log), "FAKE_CODEX_MODE": "fail_drain"}
    p_fail = subprocess.run(
        [
            *cmd[:-4],
            "--out",
            str(fail_out),
            "--log-dir",
            str(fail_logs),
        ],
        cwd=REPO_ROOT,
        env=fail_env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert p_fail.returncode != 0 and "UnknownUsageError" in p_fail.stderr
    fail_launches = [json.loads(ln) for ln in fail_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert [r["wake"] for r in fail_launches] == [1, 2, 3, 4, 5]  # Zero retries after wake 5 crash!
    fail_rows = load_saved_trials(fail_out)
    assert len(fail_rows) == 1 and fail_rows[0]["unknown_usage"] is True
    tp_fail = Path(fail_rows[0]["transcript_path"])
    assert "sk-synth-drain-secret-99" not in tp_fail.read_text(encoding="utf-8")
