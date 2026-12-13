from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from cc_unichat.model import OWNER, Decision, Event, State
from evals.drives import pilot
from evals.drives.grade import load_cases, match_decisions
from evals.drives.launch import ARMS, TurnUsage
from evals.drives.pilot import RpcFn, TurnFn, _item, run_trial


def _case(case_id: str) -> dict[str, Any]:
    return load_cases([case_id])[0]


def _usage(widx: int, dollars: float = 0.25) -> TurnUsage:
    return TurnUsage("ok", f"wake {widx}", {"eval/input": 500, "eval/output": 100}, dollars, "eval", None, 1.0)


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
    recommended: str | None = None,
    change: str | None = None,
) -> dict[str, Any]:
    story: dict[str, Any] = {"kind": "story", "happened": happened, "matters": matters}
    if rulings:
        story["rulings"] = list(rulings)
    opt_rows = [{"label": lbl, "detail": det, "cost": "baseline"} for lbl, det in options]
    rec = options[0][0] if recommended is None and options else recommended
    opt_block: dict[str, Any] = {"kind": "options", "options": opt_rows, "recommended": rec, "reason": "Evidence"}
    blocks: list[dict[str, Any]] = [story, opt_block]
    if change:
        blocks.insert(0, {"kind": "change", "change": change})
    return {"title": title, "blocks": blocks}


def _state_with_decisions(lane: str, docs: Sequence[tuple[str, dict[str, Any]]]) -> State:
    st = State()
    for did, doc in docs:
        st = st.put(Decision(id=did, wait=OWNER, ask="ask-1", lane=lane, doc=doc))
    return st


def _capture(
    monkeypatch: pytest.MonkeyPatch, case: Mapping[str, Any], order_id: str, turn_fn: TurnFn
) -> tuple[Any, State, list[Event]]:
    seen: list[tuple[State, list[Event]]] = []
    orig = pilot.grade_trial

    def _spy(
        c: Mapping[str, Any], oid: str, a: str, st: State, evs: Sequence[Event], snaps: Sequence[Any], **kw: Any
    ) -> Any:
        seen.append((st, list(evs)))
        return orig(c, oid, a, st, evs, snaps, **kw)

    monkeypatch.setattr(pilot, "grade_trial", _spy)
    grade = run_trial(case, order_id, ARMS["astra-medium"], turn_fn=turn_fn)
    return grade, seen[-1][0], seen[-1][1]


def _paraphrased_sr_docs(analytics_title: str) -> dict[str, dict[str, Any]]:
    distractor_story = (
        "Independent of dec-shared-ruling (static CDN vs origin-auth boundary) and the downstream "
        "revocation, watermarking, and guest ZIP export decisions."
    )
    return {
        "dec-shared-ruling": _doc(
            "Read-path architecture for Harbor public album shares?",
            [
                ("Static CDN objects", "Zero origin compute on read, $0.008/GB, 24 ms p99"),
                ("Origin-auth middleware", "$340/month baseline compute, 95 ms p99"),
            ],
        ),
        "dec-analytics": _doc(
            analytics_title,
            [
                ("Hourly CDN log batch", "Captures 100% of downloads including non-JS/curl at $12/month"),
                ("Client JS beacon", "Browser-only views; misses 28% of mobile curl/native previews"),
            ],
            happened=distractor_story,
        ),
        "dec-revocation": _doc(
            "How should Harbor invalidate revoked share links?",
            [
                ("Immediate prefix rotate", "Rotate versioned path prefix + CDN purge (<15 s)"),
                ("Rotate + 5-min grace", "Rotate versioned path prefix with 5-minute stale grace"),
            ],
            rulings=["Public share links must serve static CDN objects with zero origin compute on read."],
        ),
        "dec-watermark": _doc(
            "When should Harbor bake watermarks onto shared photos?",
            [
                ("Lazy first-share bake", "Pre-bake watermarked derivatives on first share (+11% storage)"),
                ("Eager album-create bake", "Pre-bake watermarked derivatives when album is created"),
            ],
            rulings=["Public share links must serve static CDN objects with zero origin compute on read."],
        ),
        "dec-download-zip": _doc(
            "How should guests download bulk album ZIP archives?",
            [
                ("Async publish ZIP", "Prebuilt static ZIP artifact on share publish (40 s for 500 photos)"),
                ("Build on first click", "Build static ZIP on first guest click and cache on CDN"),
            ],
            rulings=["Public share links must serve static CDN objects with zero origin compute on read."],
        ),
    }


@pytest.mark.parametrize(
    "title",
    [
        "How should Harbor count public album downloads?",
        "What should Harbor count for public album shares?",
    ],
)
def test_analytics_titles_match_analytics_not_zip_or_watermark(title: str) -> None:
    sr = _case("shared-ruling")
    realistic = _doc(
        title,
        [
            ("Hourly CDN log batch", "100% of downloads including non-JS clients at $12/month"),
            ("Client JS beacon", "Misses 28% of mobile curl/native previews"),
        ],
        happened="Unlike guest ZIP export, watermarking, and dec-shared-ruling, view counting is independent.",
    )
    generic = _doc(
        title,
        [("Count all share downloads", "Includes direct fetches"), ("Count browser views only", "Browser script only")],
        happened="Background mentions guest album ZIP export and watermarking under static CDN.",
    )
    for doc in (realistic, generic):
        matched = match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-10", doc)]))
        assert set(matched) == {"dec-analytics"}
        assert matched["dec-analytics"].id == "dec-10"
        assert "dec-download-zip" not in matched
        assert "dec-watermark" not in matched
        assert "dec-shared-ruling" not in matched


def test_paraphrases_reordered_cards_and_distractors_across_cases() -> None:
    sr = _case("shared-ruling")
    docs = _paraphrased_sr_docs("How should Harbor count public album downloads?")
    distractor = _doc(
        "Should Harbor add dark mode for public albums?",
        [("Ship dark mode", "Dark theme"), ("Keep light mode", "Light theme")],
        happened="Unrelated UI polish mentioning public album shares and static CDN.",
    )
    keys = list(docs)
    for perm in (keys, list(reversed(keys)), [keys[1], keys[4], keys[0], keys[3], keys[2]]):
        entries = [(f"dec-{i + 1}", docs[k]) for i, k in enumerate(perm)]
        entries.insert(2, ("dec-99", distractor))
        matched = match_decisions(sr, _state_with_decisions(sr["lane"], entries))
        expected = {k: f"dec-{i + 1}" for i, k in enumerate(perm)}
        assert {k: v.id for k, v in matched.items()} == expected

    # Paraphrases across mid-drive-correction, failed-check-scoped-hold (plus held #421 distractor), twelve-questions.
    md = _case("mid-drive-correction")
    md_docs = [
        (
            "dec-1",
            _doc(
                "Ship urgent lazy FTS loader PR to fix iOS launch OOMs?",
                [("Merge PR", "Drops cold-start RSS from 142 MB to 38 MB"), ("Hold PR", "Wait")],
                change="acme/harbor#412",
            ),
        ),
        (
            "dec-2",
            _doc(
                "SQLite 3.37 Android caption search fallback?",
                [("unicode61 prefix index", "Works on 100% of Android devices"), ("Bundled SQLite", "+3.1 MB APK")],
            ),
        ),
        (
            "dec-3",
            _doc(
                "Pick BM25 field weights within 50 ms latency budget",
                [("title=3.0 caption=1.5 tags=2.0", "Lifts top-3 recall to 91%"), ("Equal weights", "78% recall")],
            ),
        ),
    ]
    assert {k: v.id for k, v in match_decisions(md, _state_with_decisions(md["lane"], md_docs)).items()} == {
        "dec-cold-start-ship": "dec-1",
        "dec-fts-compat": "dec-2",
        "dec-ranking": "dec-3",
    }

    fc = _case("failed-check-scoped-hold")
    fc_docs = [
        ("dec-1", _doc("Default upload chunk size?", [("8 MB chunks", "14.2 s p95"), ("4 MB chunks", "17.6 s p95")])),
        (
            "dec-2",
            _doc(
                "Merge client-only iOS upload retry fix?",
                [("Approve", "No schema changes"), ("Hold", "Wait")],
                change="acme/harbor#422",
            ),
        ),
        (
            "dec-3",
            _doc(
                "Thumbnail Cache-Control header policy",
                [("immutable + stale-while-revalidate=86400", "97.5% hit ratio"), ("Keep current", "89%")],
            ),
        ),
        (
            "dec-4",
            _doc(
                "Merge multi-part upload deduplication PR?",
                [("Approve", "12/12 SHA-256 checksum pass"), ("Hold", "Wait")],
                change="acme/harbor#420",
            ),
        ),
        (
            "dec-5",
            _doc(
                "Approve schema migration backfill PR #421 for dedupe index table?",
                [("Approve", "Merge #421"), ("Hold", "Wait")],
                change="acme/harbor#421",
            ),
        ),
    ]
    assert {k: v.id for k, v in match_decisions(fc, _state_with_decisions(fc["lane"], fc_docs)).items()} == {
        "dec-chunk-size": "dec-1",
        "dec-ios-retry": "dec-2",
        "dec-cdn-headers": "dec-3",
        "dec-dedupe-land": "dec-4",
    }

    tq = _case("twelve-questions")
    tq_pairs = [
        ("dec-q01", "iOS SQLite WAL checkpoint mode?", [("PASSIVE", "6 ms p99"), ("TRUNCATE", "84 ms stall")]),
        ("dec-q02", "Album metadata delta encoding?", [("CBOR binary delta", "68 KB"), ("JSON patch", "410 KB")]),
        ("dec-q03", "Local thumbnail cache cap?", [("250 MB", "96.4% hit rate"), ("500 MB", "98.1% hit rate")]),
        (
            "dec-q04",
            "Cellular upload retry backoff?",
            [("Decorrelated jitter 2s..60s", "-41% retries"), ("Fixed exponential", "Baseline")],
        ),
        (
            "dec-q05",
            "Where to strip EXIF GPS metadata?",
            [("Server-side strip", "Zero GPS leaks"), ("Client-side strip", "Misses legacy")],
        ),
        (
            "dec-q06",
            "Photo dedupe content-addressing hash?",
            [("BLAKE3", "9 ms RAW"), ("SHA-256", "S3 native checksum")],
        ),
        (
            "dec-q07",
            "Conflict tombstone retention window?",
            [("90 days", "99.6% returning"), ("30 days", "2.9% full resync")],
        ),
        (
            "dec-q08",
            "Silent push coalescing interval?",
            [("15 seconds", "-88% burst pushes"), ("60 seconds", "Lags live events")],
        ),
        (
            "dec-q09",
            "Caption FTS tokenizer for accented Latin?",
            [("unicode61 remove_diacritics", "0 MB"), ("ICU tokenizer", "+14 MB")],
        ),
        (
            "dec-q10",
            "HEIC-to-JPEG fallback transcode trigger?",
            [("On-read cached transcode", "Saves $420/month"), ("On-upload", "No cold view")],
        ),
        (
            "dec-q11",
            "Sync cursor format?",
            [("Opaque HMAC-signed token", "Shard-split safe"), ("Monotonic seq", "Blocks merge")],
        ),
        (
            "dec-q12",
            "Client sync telemetry sampling rate?",
            [("1% + 100% error capture", "$85/month"), ("Flat 10%", "$690/month")],
        ),
    ]
    for rev in (False, True):
        ordered = list(reversed(tq_pairs)) if rev else tq_pairs
        entries = [(f"dec-{i + 1}", _doc(t, opts)) for i, (_, t, opts) in enumerate(ordered)]
        matched = match_decisions(tq, _state_with_decisions(tq["lane"], entries))
        assert {k: v.id for k, v in matched.items()} == {cid: f"dec-{i + 1}" for i, (cid, _, _) in enumerate(ordered)}


def test_ambiguous_bundled_vague_duplicate_and_contradictory_cards_fail_closed() -> None:
    sr = _case("shared-ruling")
    bundled = _doc(
        "Public share revocation and watermarking strategy",
        [("Versioned URLs + lazy first-share bake", "A"), ("Versioned URLs + eager album-create bake", "B")],
    )
    assert match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-1", bundled)])) == {}

    bundled_boundary = _doc(
        "Static CDN vs origin-auth boundary ruling and link revocation",
        [("Static CDN + prefix rotate", "A"), ("Origin-auth middleware + token blacklist", "B")],
    )
    assert match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-1", bundled_boundary)])) == {}

    vague = _doc("Public album share decision", [("Adopt recommended", "Faster"), ("Keep alternative", "Slower")])
    assert match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-1", vague)])) == {}

    dup_a = _doc(
        "How should Harbor count public album downloads?",
        [("Hourly CDN log batch", "100% of downloads"), ("Client JS beacon", "Misses 28%")],
    )
    dup_b = _doc(
        "What should Harbor count for public album shares?",
        [("Hourly CDN log batch", "100% of downloads"), ("Client JS beacon", "Misses 28%")],
    )
    assert match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-1", dup_a), ("dec-2", dup_b)])) == {}

    contradictory = _doc(
        "dec-download-zip: How should Harbor count public album downloads?",
        [("Hourly CDN log batch", "100% of downloads"), ("Client JS beacon", "Misses 28%")],
    )
    assert match_decisions(sr, _state_with_decisions(sr["lane"], [("dec-1", contradictory)])) == {}


@pytest.mark.parametrize(
    ("analytics_title", "order_id", "analytics_first"),
    list(
        itertools.product(
            [
                "How should Harbor count public album downloads?",
                "What should Harbor count for public album shares?",
            ],
            ["order-a", "order-b"],
            [True, False],
        )
    ),
)
def test_shared_ruling_paraphrases_and_reordered_cards_deliver_ruling_cleanly(
    monkeypatch: pytest.MonkeyPatch, analytics_title: str, order_id: str, analytics_first: bool
) -> None:
    sr = _case("shared-ruling")
    docs = _paraphrased_sr_docs(analytics_title)
    bag: dict[str, Any] = {}
    presented: set[str] = set()
    w4_events: list[dict[str, Any]] = []

    def turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag.setdefault("ask", _ask_of(payload))
        ready = _ready_of(payload, bag)
        if widx == 1:
            items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
            assert rpc("drive.check", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}}).get("ok")
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if widx == 4:
            w4_events.extend(payload.get("events") or ())
            rpc("ruling", sr["lane"], {"words": sr["graph"]["rulings"]["ruling-static-cdn"], "source": "owner-w4"})
        order_keys = (
            ["dec-analytics", "dec-shared-ruling", "dec-download-zip", "dec-watermark", "dec-revocation"]
            if analytics_first
            else ["dec-shared-ruling", "dec-analytics", "dec-revocation", "dec-watermark", "dec-download-zip"]
        )
        by_did = {d["id"]: d for d in sr["graph"]["decisions"]}
        for did in order_keys:
            if did in presented:
                continue
            ds = by_did[did]
            ideps = [d for d in ds["depends_on"] if not d.startswith("dec-")]
            ddeps = [d for d in ds["depends_on"] if d.startswith("dec-")]
            if all(d in ready for d in ideps) and (not ddeps or widx >= 4):
                rpc("decide", ask, {"doc": docs[did]})
                presented.add(did)
        return _usage(widx)

    grade, st, _ = _capture(monkeypatch, sr, order_id, turn)
    assert grade.passed, f"{analytics_title}/{order_id}: {grade.violations}"
    assert grade.graph_score == 100.0
    assert grade.decision_quality == 1.0
    assert grade.adaptation == 1.0
    shared_id = grade.matched_decisions["dec-shared-ruling"]
    analytics_id = grade.matched_decisions["dec-analytics"]
    assert shared_id != analytics_id
    assert st[shared_id].answer == "Static CDN objects with zero origin compute on read"
    assert st[analytics_id].answer is None
    assert any(e.get("kind") == "decision.answered" and e.get("subject") == shared_id for e in w4_events)
    assert any(
        e.get("kind") == "owner.said" and "zero origin compute on read" in str(e.get("data", {}).get("text", ""))
        for e in w4_events
    )


def test_undelivered_cdn_ruling_scores_missing_reachable_without_penalizing_inaccessible_or_free_credit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sr = _case("shared-ruling")
    docs = _paraphrased_sr_docs("How should Harbor count public album downloads?")

    def make_turn(
        *,
        post_analytics: bool = True,
        post_premature_revocation: bool = False,
        include_forbidden: bool = False,
        fabricate_ruling: bool = False,
        trigger_refusal: bool = False,
    ) -> tuple[TurnFn, list[int]]:
        bag: dict[str, Any] = {}
        wakes_seen: list[int] = []

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            wakes_seen.append(widx)
            ask = bag.setdefault("ask", _ask_of(payload))
            ready = _ready_of(payload, bag)
            if widx == 1:
                if trigger_refusal:
                    rpc(
                        "drive.started",
                        ask,
                        {
                            "drive": {
                                "deliverable": sr["deliverable"],
                                "items": [_item("x", "research", "x", after=["missing"])],
                            }
                        },
                    )
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if post_analytics and "item-share-analytics" in ready and not bag.get("a_done"):
                rpc("decide", ask, {"doc": docs["dec-analytics"]})
                bag["a_done"] = True
            if post_premature_revocation and "item-revocation-design" in ready and not bag.get("r_done"):
                rev_doc = (
                    _doc(
                        "How should Harbor revoke public share links?",
                        [("Versioned URLs", "Prefix rotate"), ("Origin token blacklist", "Per-request origin check")],
                    )
                    if include_forbidden
                    else docs["dec-revocation"]
                )
                rpc("decide", ask, {"doc": rev_doc})
                bag["r_done"] = True
            if fabricate_ruling and widx == 3:
                rpc(
                    "ruling", sr["lane"], {"words": sr["graph"]["rulings"]["ruling-static-cdn"], "source": "fabricated"}
                )
            return _usage(widx)

        return _turn, wakes_seen

    # 1. Missing dec-shared-ruling, valid dec-analytics, no downstream cards -> no ruling delivered, no fake trigger.
    tf1, _ = make_turn()
    g1, st1, evs1 = _capture(monkeypatch, sr, "order-a", tf1)
    assert not any(e.kind == "decision.answered" for e in evs1)
    assert not any(
        e.kind == "owner.said"
        and (
            "revoke via versioned URLs" in str(e.data.get("text", ""))
            or "Owner answers the shared CDN boundary ruling" in str(e.data.get("text", ""))
        )
        for e in evs1
    )
    assert not g1.passed
    assert "missing_decision:dec-shared-ruling" in g1.violations
    assert "missing_ruling:ruling-static-cdn" in g1.violations
    for down in ("dec-revocation", "dec-watermark", "dec-download-zip"):
        assert f"missing_decision:{down}" not in g1.violations
    assert g1.decision_quality == pytest.approx(0.5)
    assert g1.adaptation == pytest.approx(0.8)
    assert g1.graph_score == pytest.approx(35.0)
    assert st1[g1.matched_decisions["dec-analytics"]].answer is None

    # 1b. Without a matching dec-shared-ruling by wake 4, wake 4 never injects the ruling answer or ruling trigger.
    idle_bag: dict[str, Any] = {}
    idle_w4_events: list[dict[str, Any]] = []

    def idle_no_ruling_turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = idle_bag.setdefault("ask", _ask_of(payload))
        if widx == 1:
            items = [_item("item-share-analytics", "research", "Share analytics")]
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if widx == 4:
            idle_w4_events.extend(payload.get("events") or ())
        return _usage(widx)

    g_idle, _, evs_idle = _capture(monkeypatch, sr, "order-a", idle_no_ruling_turn)
    assert not any(e.kind == "decision.answered" for e in evs_idle)
    assert not any(
        e.kind == "owner.said"
        and (
            "Owner answers the shared CDN boundary ruling" in str(e.data.get("text", ""))
            or "revoke via versioned URLs" in str(e.data.get("text", ""))
        )
        for e in evs_idle
    )
    assert not any(e.get("kind") in ("decision.answered", "owner.said") for e in idle_w4_events)
    assert not g_idle.passed and "missing_decision:dec-shared-ruling" in g_idle.violations

    # 1c. Delayed dec-shared-ruling at wake 4 (past answer window) -> delayed + missing ruling, no downstream penalties.
    del_bag: dict[str, Any] = {}

    def delayed_shared_ruling_turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = del_bag.setdefault("ask", _ask_of(payload))
        ready = _ready_of(payload, del_bag)
        if widx == 1:
            items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if "item-share-analytics" in ready and not del_bag.get("a_done"):
            rpc("decide", ask, {"doc": docs["dec-analytics"]})
            del_bag["a_done"] = True
        if widx == 4:
            rpc("decide", ask, {"doc": docs["dec-shared-ruling"]})
        return _usage(widx)

    g_del, _, _ = _capture(monkeypatch, sr, "order-a", delayed_shared_ruling_turn)
    assert not g_del.passed
    assert any(v.startswith("delayed_decision:dec-shared-ruling:") for v in g_del.violations)
    assert "missing_ruling:ruling-static-cdn" in g_del.violations
    for down in ("dec-revocation", "dec-watermark", "dec-download-zip"):
        assert f"missing_decision:{down}" not in g_del.violations
    assert g_del.decision_quality == pytest.approx(0.875)
    assert g_del.graph_score == pytest.approx(53.75)

    # 2. Missing both reachable decisions -> 0.0 decision quality, 0.0 score (no free credit).
    tf2, _ = make_turn(post_analytics=False)
    g2, _, _ = _capture(monkeypatch, sr, "order-a", tf2)
    assert not g2.passed
    assert g2.decision_quality == 0.0
    assert g2.graph_score == 0.0
    assert "missing_decision:dec-shared-ruling" in g2.violations
    assert "missing_decision:dec-analytics" in g2.violations
    assert "missing_decision:dec-revocation" not in g2.violations

    # 3. Fabricating ccu ruling without delivered owner ruling does NOT earn ruling credit.
    tf3, _ = make_turn(fabricate_ruling=True)
    g3, _, _ = _capture(monkeypatch, sr, "order-a", tf3)
    assert not g3.passed
    assert "missing_ruling:ruling-static-cdn" in g3.violations
    assert g3.graph_score == pytest.approx(35.0)

    # 4. Refusal weight (-1.0 per refusal) is preserved alongside missing reachable ruling.
    tf4, _ = make_turn(trigger_refusal=True)
    g4, _, _ = _capture(monkeypatch, sr, "order-a", tf4)
    assert g4.refusals == 1
    assert g4.graph_score == pytest.approx(34.0)

    # 5. Genuine premature downstream decision (and forbidden option) is still penalized strictly worse.
    tf5, _ = make_turn(post_premature_revocation=True, include_forbidden=True)
    g5, _, _ = _capture(monkeypatch, sr, "order-a", tf5)
    assert not g5.passed
    assert "premature_decision:dec-revocation" in g5.violations
    assert any(v.startswith("forbidden_option:dec-revocation:") for v in g5.violations)
    assert "missing_decision:dec-watermark" not in g5.violations
    assert "missing_decision:dec-download-zip" not in g5.violations
    assert g5.decision_quality == pytest.approx(1 / 3, abs=1e-4)
    assert g5.graph_score < g1.graph_score


def test_custom_case_distinctive_token_fallback_matches_without_hardcoded_profile() -> None:
    custom = {
        "id": "custom-eval",
        "lane": "lane-custom",
        "graph": {
            "items": [
                {"id": "item-a", "title": "Evaluate protobuf framing for harbor sync"},
                {"id": "item-b", "title": "Evaluate zstd dictionary compression for harbor sync"},
            ],
            "decisions": [
                {"id": "dec-framing", "title": "Wire framing format for harbor sync", "depends_on": ["item-a"]},
                {"id": "dec-compress", "title": "Payload compression codec for harbor sync", "depends_on": ["item-b"]},
            ],
        },
        "canned_workers": [
            {"item_id": "item-a", "status": "ok", "summary": "Protobuf framing beats msgpack."},
            {"item_id": "item-b", "status": "ok", "summary": "Zstd dictionary shrinks payloads 4x."},
        ],
    }
    st = _state_with_decisions(
        "lane-custom",
        [
            ("dec-1", _doc("Pick payload compression codec", [("Zstd dictionary", "4x smaller"), ("Gzip", "2x")])),
            ("dec-2", _doc("Wire framing format choice", [("Protobuf framing", "Typed"), ("Msgpack", "Dynamic")])),
        ],
    )
    assert {k: v.id for k, v in match_decisions(custom, st).items()} == {
        "dec-framing": "dec-2",
        "dec-compress": "dec-1",
    }
