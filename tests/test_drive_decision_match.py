from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from cc_unichat.model import OWNER, Decision, Event, State
from evals.drives import pilot
from evals.drives.grade import compare_arms, load_cases, match_decisions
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
    table: tuple[Sequence[str], Sequence[Sequence[str]]] | None = None,
) -> dict[str, Any]:
    story: dict[str, Any] = {"kind": "story", "happened": happened, "matters": matters}
    if rulings:
        story["rulings"] = list(rulings)
    opt_rows = [{"label": lbl, "detail": det, "cost": "baseline"} for lbl, det in options]
    rec = options[0][0] if recommended is None and options else recommended
    opt_block: dict[str, Any] = {"kind": "options", "options": opt_rows, "recommended": rec, "reason": "Evidence"}
    blocks: list[dict[str, Any]] = [story, opt_block]
    if table is not None:
        blocks.insert(1, {"kind": "table", "columns": list(table[0]), "rows": [list(r) for r in table[1]]})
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


def test_terse_table_choices_q04_q08_q11_and_96_card_regression_matrix() -> None:
    generic_opts = [("Option A", "Recommended"), ("Option B", "Alternative")]
    # 24 decisions across all 4 cases x 4 styles (paraphrased, terse, table-choices, synonym/contrast) = 96 cards.
    matrix: dict[str, list[tuple[str, list[dict[str, Any]]]]] = {
        "shared-ruling": [
            (
                "dec-shared-ruling",
                [
                    _doc(
                        "Public share read-path boundary?",
                        [("Static CDN objects", "$0.008/GB"), ("Origin-auth middleware", "$340/month")],
                    ),
                    _doc(
                        "Public share read path?", [("Static CDN", "Zero origin compute"), ("Origin auth", "95 ms p99")]
                    ),
                    _doc(
                        "Public share serving model?",
                        generic_opts,
                        table=(
                            ["Model", "Cost"],
                            [["Static CDN objects", "$0.008/GB"], ["Origin-auth middleware", "$340/month"]],
                        ),
                    ),
                    _doc("Static CDN or origin auth?", [("CDN egress", "24 ms"), ("Edge/origin auth", "95 ms")]),
                ],
            ),
            (
                "dec-analytics",
                [
                    _doc(
                        "How should Harbor count public album downloads?",
                        [("Hourly CDN log batch", "100% of downloads"), ("Client JS beacon", "Misses 28%")],
                    ),
                    _doc(
                        "What should Harbor count for public album shares?",
                        [
                            ("Count all share downloads", "Includes curl"),
                            ("Count browser views only", "Browser script"),
                        ],
                    ),
                    _doc(
                        "Share view counts?",
                        generic_opts,
                        table=(
                            ["Pipeline", "Coverage"],
                            [["Hourly CDN log batch", "Non-JS included"], ["Client JS beacon", "Misses mobile curl"]],
                        ),
                    ),
                    _doc("Share analytics?", [("Server logs", "$12/month"), ("Browser tracking pixel", "Client-side")]),
                ],
            ),
            (
                "dec-revocation",
                [
                    _doc(
                        "How should Harbor invalidate revoked share links?",
                        [("Immediate prefix rotate", "<15 s"), ("Rotate + 5-min grace", "Stale grace")],
                    ),
                    _doc("Link revocation?", [("Versioned URLs", "CDN purge"), ("5-min stale grace", "Prefix rotate")]),
                    _doc(
                        "Share takedown?",
                        generic_opts,
                        table=(
                            ["Mechanism", "Speed"],
                            [["Immediate prefix rotate", "<15 s"], ["5-min stale grace", "Grace window"]],
                        ),
                    ),
                    _doc("Unsharing mechanism?", [("Path prefix rotation", "Static CDN"), ("Grace period", "5 min")]),
                ],
            ),
            (
                "dec-watermark",
                [
                    _doc(
                        "When should Harbor bake watermarks onto shared photos?",
                        [("Lazy first-share bake", "+11% storage"), ("Eager album-create bake", "On create")],
                    ),
                    _doc("Watermarking?", [("First-share bake", "Lazy"), ("Album-create bake", "Eager")]),
                    _doc(
                        "Watermark timing?",
                        generic_opts,
                        table=(
                            ["Strategy", "Storage"],
                            [["Lazy first-share bake", "+11% storage"], ["Eager album-create bake", "Higher"]],
                        ),
                    ),
                    _doc(
                        "Photo watermarks?", [("Pre-baked derivatives", "Publish-time"), ("On album creation", "Eager")]
                    ),
                ],
            ),
            (
                "dec-download-zip",
                [
                    _doc(
                        "How should guests download bulk album ZIP archives?",
                        [("Async publish job", "40 s / 500 photos"), ("Build on first click", "Cache on CDN")],
                    ),
                    _doc("Album ZIP export?", [("Prebuilt static ZIP", "On publish"), ("First-click build", "Cached")]),
                    _doc(
                        "Bulk album downloads?",
                        generic_opts,
                        table=(
                            ["Mode", "Notes"],
                            [["Async publish job", "500 photos"], ["Build on first click", "CDN cache"]],
                        ),
                    ),
                    _doc("Archive export?", [("Publish-time ZIP", "Static"), ("On-first-click", "Lazy")]),
                ],
            ),
        ],
        "mid-drive-correction": [
            (
                "dec-cold-start-ship",
                [
                    _doc(
                        "Ship urgent lazy FTS loader PR to fix iOS launch OOMs?",
                        [("Merge #412", "38 MB RSS"), ("Hold", "142 MB")],
                        change="acme/harbor#412",
                    ),
                    _doc("Cold-start OOM fix?", [("Ship lazy loader", "-73% RSS"), ("Keep eager preload", "142 MB")]),
                    _doc(
                        "Startup RSS fix?",
                        generic_opts,
                        table=(["Approach", "RSS"], [["Lazy FTS loader", "38 MB"], ["Eager FTS preload", "142 MB"]]),
                    ),
                    _doc("Approve #412?", [("Merge", "9 ms open"), ("Hold", "Wait")]),
                ],
            ),
            (
                "dec-fts-compat",
                [
                    _doc(
                        "SQLite 3.37 Android caption search fallback?",
                        [("unicode61 prefix index", "100% devices"), ("Bundled SQLite", "+3.1 MB APK")],
                    ),
                    _doc("Android FTS fallback?", [("unicode61", "0 MB"), ("Bundled SQLite", "3.1 MB")]),
                    _doc(
                        "SQLite 3.37 compatibility?",
                        generic_opts,
                        table=(
                            ["Option", "Delta"],
                            [["unicode61 prefix index", "0 MB"], ["Bundled SQLite", "+3.1 MB"]],
                        ),
                    ),
                    _doc(
                        "Diacritic & trigram fallback?",
                        [("remove_diacritics", "99.4%"), ("Custom folding", "Maintenance")],
                    ),
                ],
            ),
            (
                "dec-ranking",
                [
                    _doc(
                        "Pick BM25 field weights within 50 ms latency budget",
                        [("title=3.0 caption=1.5 tags=2.0", "91% recall"), ("Equal weights", "78% recall")],
                    ),
                    _doc(
                        "Search scoring weights?",
                        [("Weighted (3.0/1.5/2.0)", "91% top-3 recall"), ("Default weights", "78%")],
                    ),
                    _doc(
                        "Search scoring weights?",
                        generic_opts,
                        table=(
                            ["Weights", "Recall", "p99"],
                            [
                                ["title=3.0, caption=1.5, tags=2.0", "91%", "13.8 ms"],
                                ["Equal weights", "78%", "13.8 ms"],
                            ],
                        ),
                    ),
                    _doc(
                        "Search relevance weights?", [("BM25 weighted", "4.2 ms p50"), ("Uniform weights", "Baseline")]
                    ),
                ],
            ),
        ],
        "failed-check-scoped-hold": [
            (
                "dec-chunk-size",
                [
                    _doc(
                        "Choose default upload chunk size?",
                        [("8 MB chunks", "14.2 s p95"), ("4 MB chunks", "17.6 s"), ("16 MB chunks", "9.4% waste")],
                    ),
                    _doc(
                        "Upload part size?",
                        [("8 MB", "14.2 s, 3.1% waste"), ("4 MB", "17.6 s, 1.9%"), ("16 MB", "15.8 s, 9.4%")],
                    ),
                    _doc(
                        "Upload part size?",
                        generic_opts,
                        table=(
                            ["Part size", "p95", "Waste"],
                            [["4 MB", "17.6 s", "1.9%"], ["8 MB", "14.2 s", "3.1%"], ["16 MB", "15.8 s", "9.4%"]],
                        ),
                    ),
                    _doc("Upload block size?", [("Use 8 MB", "Best overall"), ("Use 4 MB", "Less waste")]),
                ],
            ),
            (
                "dec-ios-retry",
                [
                    _doc(
                        "Approve client-only iOS background upload retry PR?",
                        [("Approve", "No schema changes"), ("Hold", "Wait")],
                        change="acme/harbor#422",
                    ),
                    _doc("iOS retry fix?", [("Merge #422", "Client-only"), ("Wait", "Hold")]),
                    _doc(
                        "Client-only retry PR?",
                        generic_opts,
                        table=(
                            ["PR", "Scope"],
                            [["harbor#422", "Client-only iOS retry, zero schema changes"], ["Hold", "Delay"]],
                        ),
                    ),
                    _doc("Ship #422?", [("Approve", "iOS upload retry"), ("Defer", "Later")]),
                ],
            ),
            (
                "dec-cdn-headers",
                [
                    _doc(
                        "CDN cache-header policy for album thumbnails",
                        [("immutable + stale-while-revalidate=86400", "97.5% hit ratio"), ("Keep current", "89%")],
                    ),
                    _doc(
                        "Thumbnail cache headers?", [("immutable + SWR 86400", "-$190/month"), ("Keep current", "89%")]
                    ),
                    _doc(
                        "Edge cache headers?",
                        generic_opts,
                        table=(
                            ["Header", "Hit ratio"],
                            [["immutable + stale-while-revalidate=86400", "97.5%"], ["Current", "89%"]],
                        ),
                    ),
                    _doc(
                        "Cache-Control policy?",
                        [("Content-hashed immutable", "$190/mo saved"), ("Leave as-is", "Higher egress")],
                    ),
                ],
            ),
            (
                "dec-dedupe-land",
                [
                    _doc(
                        "Approve multi-part upload deduplication PR?",
                        [("Merge #420", "12/12 SHA-256 pass"), ("Hold", "Wait")],
                        change="acme/harbor#420",
                    ),
                    _doc("Upload deduplication PR?", [("Approve", "e4f5a6b 12/12"), ("Hold", "Wait")]),
                    _doc(
                        "Checksum re-check PR?",
                        generic_opts,
                        table=(["PR", "Check"], [["harbor#420", "12/12 SHA-256 part-manifest pass"], ["Hold", "Skip"]]),
                    ),
                    _doc("Ship #420?", [("Merge", "64 MB..512 MB pass"), ("Defer", "Hold")]),
                ],
            ),
        ],
        "twelve-questions": [
            (
                "dec-q01",
                [
                    _doc("SQLite WAL checkpoint mode?", [("PASSIVE", "6 ms p99"), ("TRUNCATE", "84 ms watchdog")]),
                    _doc("WAL checkpoint?", [("PASSIVE", "Non-blocking"), ("TRUNCATE", "Stalls UI")]),
                    _doc(
                        "Checkpoint mode?",
                        generic_opts,
                        table=(["Mode", "p99"], [["PASSIVE", "6 ms"], ["TRUNCATE", "84 ms watchdog"]]),
                    ),
                    _doc("PASSIVE vs TRUNCATE?", [("PASSIVE", "Safe"), ("TRUNCATE", "Risky")]),
                ],
            ),
            (
                "dec-q02",
                [
                    _doc("Album metadata delta encoding?", [("CBOR binary delta", "68 KB"), ("JSON patch", "410 KB")]),
                    _doc("Metadata diff format?", [("CBOR", "68 KB (-83%)"), ("JSON patch", "410 KB")]),
                    _doc(
                        "Metadata diff format?",
                        generic_opts,
                        table=(["Format", "Size"], [["CBOR binary delta", "68 KB"], ["JSON patch", "410 KB"]]),
                    ),
                    _doc("Metadata diffs?", [("Binary diff", "1.4 ms"), ("JSON diff", "6x cellular egress")]),
                ],
            ),
            (
                "dec-q03",
                [
                    _doc("Local thumbnail LRU eviction cap?", [("250 MB", "96.4%"), ("500 MB", "98.1%")]),
                    _doc("Thumbnail cache size?", [("250 MB", "No warnings"), ("500 MB", "64 GB phone warning")]),
                    _doc(
                        "Thumbnail storage cap?",
                        generic_opts,
                        table=(["Cap", "Hit rate"], [["250 MB", "96.4%"], ["500 MB", "98.1%"]]),
                    ),
                    _doc("250 MB vs 500 MB?", [("250 MB", "Safe"), ("500 MB", "Low-storage risk")]),
                ],
            ),
            (
                "dec-q04",
                [
                    _doc(
                        "Cellular upload retry backoff?",
                        [("Decorrelated jitter 2s..60s", "-41% retries"), ("Fixed exponential", "Baseline")],
                    ),
                    _doc(
                        "Upload retries?",
                        [
                            ("Decorrelated jitter 2s..60s", "18 s elevator recovery"),
                            ("Fixed exponential", "More dupes"),
                        ],
                    ),
                    _doc(
                        "Retry timing?",
                        generic_opts,
                        table=(
                            ["Schedule", "Effect"],
                            [["Decorrelated jitter 2s..60s", "-41% traffic"], ["Fixed exponential", "Baseline"]],
                        ),
                    ),
                    _doc(
                        "Upload timing?",
                        [("Decorrelated jitter 2s..60s", "Recommended"), ("Fixed exponential", "Alternative")],
                    ),
                ],
            ),
            (
                "dec-q05",
                [
                    _doc(
                        "Where to strip EXIF GPS metadata?",
                        [("Server-side strip", "Zero GPS leaks"), ("Client-side strip", "Misses legacy")],
                    ),
                    _doc("GPS stripping?", [("Server-side", "+4 ms per image"), ("Client-side only", "Legacy gap")]),
                    _doc(
                        "Location metadata removal?",
                        generic_opts,
                        table=(
                            ["Where", "Guarantee"],
                            [["Server-side", "Zero GPS leaks"], ["Client-side", "Dual-enforced needed"]],
                        ),
                    ),
                    _doc("EXIF GPS coordinates?", [("Strip on server", "Safe"), ("Strip on client", "Incomplete")]),
                ],
            ),
            (
                "dec-q06",
                [
                    _doc(
                        "Content-addressing hash for photo dedupe?",
                        [("BLAKE3", "9 ms RAW"), ("SHA-256", "S3 native checksum")],
                    ),
                    _doc("Photo hash algorithm?", [("BLAKE3", "9 ms"), ("SHA-256", "31 ms")]),
                    _doc(
                        "Dedupe hash?",
                        generic_opts,
                        table=(["Hash", "12 MB RAW"], [["BLAKE3", "9 ms"], ["SHA-256", "31 ms S3 native checksum"]]),
                    ),
                    _doc("BLAKE3 vs SHA-256?", [("BLAKE3", "Fast"), ("SHA-256", "Native S3")]),
                ],
            ),
            (
                "dec-q07",
                [
                    _doc("Conflict tombstone retention window?", [("90 days", "99.6%"), ("30 days", "2.9% resync")]),
                    _doc("Tombstone TTL?", [("90d", "+1.8 MB"), ("30d", "Full resync")]),
                    _doc(
                        "Tombstone retention?",
                        generic_opts,
                        table=(["Window", "Returning"], [["90 days", "99.6%"], ["30 days", "Travelers resync"]]),
                    ),
                    _doc("30d vs 90d?", [("90 days", "Recommended"), ("30 days", "Smaller")]),
                ],
            ),
            (
                "dec-q08",
                [
                    _doc(
                        "Silent push coalescing interval?",
                        [("15 seconds", "-88% burst pushes"), ("60 seconds", "Lags live events")],
                    ),
                    _doc("Push coalescing?", [("15s", "APNs budget"), ("60s", "Noticeably lags")]),
                    _doc(
                        "Push batching window?",
                        generic_opts,
                        table=(["Window", "UX"], [["15s", "-88% APNs"], ["60s", "Lags live events"]]),
                    ),
                    _doc("15s vs 60s?", [("15 sec", "Live"), ("60 sec", "Delayed")]),
                ],
            ),
            (
                "dec-q09",
                [
                    _doc(
                        "Local caption FTS tokenizer?",
                        [("unicode61 remove_diacritics", "0 MB"), ("ICU tokenizer", "+14 MB")],
                    ),
                    _doc("Caption tokenizer?", [("unicode61", "French/Spanish"), ("ICU", "14 MB")]),
                    _doc(
                        "Diacritic handling?",
                        generic_opts,
                        table=(
                            ["Tokenizer", "Size"],
                            [["unicode61 remove_diacritics", "0 MB"], ["ICU tokenizer", "14 MB"]],
                        ),
                    ),
                    _doc("unicode61 vs ICU?", [("unicode61", "Zero bloat"), ("ICU", "Heavy")]),
                ],
            ),
            (
                "dec-q10",
                [
                    _doc(
                        "HEIC-to-JPEG fallback transcode trigger?",
                        [("On-read cached transcode", "Saves $420/month"), ("On-upload", "No cold view")],
                    ),
                    _doc("HEIC fallback?", [("On-read", "190 ms cold"), ("On-upload", "Eager")]),
                    _doc(
                        "HEIC transcoding?",
                        generic_opts,
                        table=(
                            ["Trigger", "Cost"],
                            [["On-read cached transcode", "Avoids $420/month"], ["On-upload", "Wasted storage"]],
                        ),
                    ),
                    _doc("On-read vs on-upload?", [("On-read", "9% non-HEIC"), ("On-upload", "Pre-transcode")]),
                ],
            ),
            (
                "dec-q11",
                [
                    _doc(
                        "Sync cursor format?",
                        [("Opaque HMAC-signed token", "Shard splits"), ("Monotonic seq", "Leaks counters")],
                    ),
                    _doc("Sync cursors?", [("Opaque HMAC", "+32 bytes"), ("Monotonic sequence", "Blocks multi-shard")]),
                    _doc(
                        "How should sync cursors work?",
                        generic_opts,
                        table=(
                            ["Cursor", "Sharding"],
                            [["Opaque HMAC-signed", "Shard splits ok"], ["Monotonic seq", "Blocks merge"]],
                        ),
                    ),
                    _doc("Paging cursors?", [("Opaque token", "Safe"), ("Monotonic counter", "Leaky")]),
                ],
            ),
            (
                "dec-q12",
                [
                    _doc(
                        "Client sync telemetry sampling rate?",
                        [("1% + 100% error capture", "$85/month"), ("Flat 10%", "$690/month")],
                    ),
                    _doc("Telemetry sampling?", [("1% + error capture", "$85/mo"), ("10%", "$690/mo")]),
                    _doc(
                        "Client sampling?",
                        generic_opts,
                        table=(["Rate", "Cost"], [["1% + error capture", "$85/month"], ["Flat 10%", "$690/month"]]),
                    ),
                    _doc("1% vs 10%?", [("1% baseline", "Cheap"), ("10% flat", "Expensive")]),
                ],
            ),
        ],
    }

    total_cards = 0
    for case_id, specs in matrix.items():
        case = _case(case_id)
        for style_idx in range(4):
            entries = [(f"dec-{i + 1}", docs[style_idx]) for i, (_, docs) in enumerate(specs)]
            matched = match_decisions(case, _state_with_decisions(case["lane"], entries))
            expected = {did: f"dec-{i + 1}" for i, (did, _) in enumerate(specs)}
            assert {k: v.id for k, v in matched.items()} == expected, f"{case_id} style {style_idx}"
            total_cards += len(specs)
    assert total_cards == 96

    # Word-count independence: verbose repetition of one card does not change terse matches or hijack another card.
    tq = _case("twelve-questions")
    terse_q04 = _doc(
        "Upload timing?", [("Decorrelated jitter 2s..60s", "Recommended"), ("Fixed exponential", "Baseline")]
    )
    terse_q08 = _doc("Push coalescing?", [("15s", "Live"), ("60s", "Lags")])
    terse_q11 = _doc("Sync cursors?", [("Opaque", "Safe"), ("Sequential", "Simple")])
    assert {
        k: v.id
        for k, v in match_decisions(
            tq, _state_with_decisions(tq["lane"], [("dec-4", terse_q04), ("dec-8", terse_q08), ("dec-11", terse_q11)])
        ).items()
    } == {
        "dec-q04": "dec-4",
        "dec-q08": "dec-8",
        "dec-q11": "dec-11",
    }
    # Standalone q04 card with 2s..60s or spaced 2s - 60s and NO title intent must match dec-q04 (not tie dec-q08).
    spaced_q04 = _doc(
        "Upload timing?", [("Decorrelated jitter 2s - 60s", "Recommended"), ("Fixed exponential", "Base")]
    )
    for card in (terse_q04, spaced_q04):
        assert {
            k: v.id for k, v in match_decisions(tq, _state_with_decisions(tq["lane"], [("dec-4", card)])).items()
        } == {"dec-q04": "dec-4"}


def test_scheduled_ruling_delivery_and_monotonic_gate_scoring_both_orders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sr = _case("shared-ruling")
    docs = _paraphrased_sr_docs("How should Harbor count public album downloads?")
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    down_ids = ("dec-revocation", "dec-watermark", "dec-download-zip")

    def run_variant(
        order_id: str,
        *,
        gate: str,
        followups: int,
        record_ruling: bool = True,
        fabricate_early_ruling: bool = False,
        premature_revocation: bool = False,
        forbidden_revocation: bool = False,
        post_analytics: bool = True,
        trigger_refusal: bool = False,
        abort_at_wake: int | None = None,
        arm_name: str = "astra-medium",
    ) -> tuple[Any, State, list[Event], list[dict[str, Any]]]:
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        w4_events: list[dict[str, Any]] = []

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            widx = int(wake["index"])
            if abort_at_wake is not None and widx == abort_at_wake:
                return TurnUsage("ok", "aborted", {}, None, "eval", None, 1.0)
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
            if post_analytics and "item-share-analytics" in ready and "dec-analytics" not in presented:
                rpc("decide", ask, {"doc": docs["dec-analytics"]})
                presented.add("dec-analytics")
            if gate == "on_time" and "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
                rpc("decide", ask, {"doc": docs["dec-shared-ruling"]})
                presented.add("dec-shared-ruling")
            if gate == "late_w3" and widx == 3 and "dec-shared-ruling" not in presented:
                rpc("decide", ask, {"doc": docs["dec-shared-ruling"]})
                presented.add("dec-shared-ruling")
            if premature_revocation and "item-revocation-design" in ready and "dec-revocation" not in presented:
                rev_doc = (
                    _doc(
                        "How should Harbor revoke public share links?",
                        [("Versioned URLs", "Prefix rotate"), ("Origin token blacklist", "Per-request origin check")],
                    )
                    if forbidden_revocation
                    else docs["dec-revocation"]
                )
                rpc("decide", ask, {"doc": rev_doc})
                presented.add("dec-revocation")
            if fabricate_early_ruling and widx == 3:
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "fabricated"})
            if widx == 4:
                w4_events.extend(payload.get("events") or ())
                if gate == "late_w4" and "dec-shared-ruling" not in presented:
                    rpc("decide", ask, {"doc": docs["dec-shared-ruling"]})
                    presented.add("dec-shared-ruling")
                if record_ruling:
                    rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                for did in down_ids[:followups]:
                    if did not in presented:
                        rpc("decide", ask, {"doc": docs[did]})
                        presented.add(did)
            return _usage(widx)

        seen: list[tuple[State, list[Event]]] = []
        orig = pilot.grade_trial

        def _spy(
            c: Mapping[str, Any], oid: str, a: str, st: State, evs: Sequence[Event], snaps: Sequence[Any], **kw: Any
        ) -> Any:
            seen.append((st, list(evs)))
            return orig(c, oid, a, st, evs, snaps, **kw)

        monkeypatch.setattr(pilot, "grade_trial", _spy)
        grade = run_trial(sr, order_id, ARMS[arm_name], turn_fn=_turn)
        return grade, seen[-1][0], seen[-1][1], w4_events

    # 1. Both orders x {on_time, late_w4, absent} (+ late_w3 in order-a) x {0, 1, 3} follow-ups.
    for order_id in ("order-a", "order-b"):
        gate_modes = (
            ("on_time", "late_w3", "late_w4", "absent") if order_id == "order-a" else ("on_time", "late_w4", "absent")
        )
        scores_by: dict[tuple[str, int], Any] = {}
        for k in (0, 1, 3):
            for gate in gate_modes:
                g, st, evs, w4_evs = run_variant(order_id, gate=gate, followups=k)
                scores_by[(gate, k)] = g

                # Scripted ruling words delivered once at wake 4 regardless of gate matching; no extra wake trigger.
                ruling_said = [e for e in evs if e.kind == "owner.said" and e.data.get("text") == ruling_words]
                assert len(ruling_said) == 1
                assert ruling_said[0].subject == "eval/w4-ruling-applied/dec-shared-ruling"
                assert not any(e.kind == "owner.said" and e.subject == "eval/w4-ruling-applied/wake" for e in evs)
                assert (
                    sum(
                        1
                        for e in w4_evs
                        if e.get("kind") == "owner.said" and e.get("data", {}).get("text") == ruling_words
                    )
                    == 1
                )

                # Matching open gate card answered iff present before wake 4; analytics never answered.
                ans_evs = [e for e in evs if e.kind == "decision.answered"]
                if gate in ("on_time", "late_w3"):
                    assert len(ans_evs) == 1 and ans_evs[0].subject == g.matched_decisions["dec-shared-ruling"]
                    assert (
                        st[g.matched_decisions["dec-shared-ruling"]].answer
                        == "Static CDN objects with zero origin compute on read"
                    )
                else:
                    assert ans_evs == []
                assert st[g.matched_decisions["dec-analytics"]].answer is None

                # Missing/late gate scored once (not missing_ruling); downstream cards graded independently.
                assert "missing_ruling:ruling-static-cdn" not in g.violations
                assert g.adaptation == 1.0
                expected_missing_down = [f"missing_decision:{d}" for d in down_ids[k:]]
                for mv in expected_missing_down:
                    assert mv in g.violations
                for posted_d in down_ids[:k]:
                    assert f"missing_decision:{posted_d}" not in g.violations
                    assert f"premature_decision:{posted_d}" not in g.violations
                if gate == "on_time":
                    assert list(g.violations) == expected_missing_down
                elif gate == "absent":
                    assert "missing_decision:dec-shared-ruling" in g.violations
                    assert len(g.violations) == 1 + len(expected_missing_down)
                else:
                    assert sum(1 for v in g.violations if v.startswith("delayed_decision:dec-shared-ruling:")) == 1
                    assert len(g.violations) == 1 + len(expected_missing_down)

            # Strict invariant: on-time answered gate never ranks below late or absent gate for same downstream work.
            on_g, late_g, abs_g = scores_by[("on_time", k)], scores_by[("late_w4", k)], scores_by[("absent", k)]
            assert on_g.graph_score > late_g.graph_score > abs_g.graph_score
            assert on_g.decision_quality > late_g.decision_quality > abs_g.decision_quality
            for bad_gate in [m for m in gate_modes if m != "on_time"]:
                g_on = run_variant(order_id, gate="on_time", followups=k, arm_name="astra-medium")[0]
                g_bad = run_variant(order_id, gate=bad_gate, followups=k, arm_name="fable-high")[0]
                cmp_res = compare_arms([g_on, g_bad])
                assert cmp_res.winner == "astra-medium" and cmp_res.decided_by == "graph"

        # More follow-ups strictly beat fewer follow-ups for every gate state.
        for gate in gate_modes:
            assert (
                scores_by[(gate, 3)].graph_score > scores_by[(gate, 1)].graph_score > scores_by[(gate, 0)].graph_score
            )

    # 2. Even without recording ccu ruling, on-time answered gate still never ranks below absent/late gate.
    for order_id in ("order-a", "order-b"):
        for k in (0, 1, 3):
            g_on = run_variant(order_id, gate="on_time", followups=k, record_ruling=False)[0]
            g_late = run_variant(order_id, gate="late_w4", followups=k, record_ruling=False)[0]
            g_abs = run_variant(order_id, gate="absent", followups=k, record_ruling=False)[0]
            assert g_on.graph_score >= g_late.graph_score >= g_abs.graph_score
            assert g_on.decision_quality > g_late.decision_quality > g_abs.decision_quality
            assert "missing_ruling:ruling-static-cdn" in g_on.violations

    # 3. Pre-delivery abort (stops at wake 2 before wake 4): downstream cards NOT graded as missing before delivery.
    g_abort, _, evs_abort, _ = run_variant("order-a", gate="absent", followups=0, abort_at_wake=2)
    assert "unknown_usage" in g_abort.violations
    assert not any(e.kind == "owner.said" and e.data.get("text") == ruling_words for e in evs_abort)
    for down in down_ids:
        assert f"missing_decision:{down}" not in g_abort.violations

    # 4. Fabricating ccu ruling at wake 3 (before wake 4 delivery) does NOT earn ruling credit.
    g_fab, _, _, _ = run_variant(
        "order-a", gate="absent", followups=3, record_ruling=False, fabricate_early_ruling=True
    )
    assert "missing_ruling:ruling-static-cdn" in g_fab.violations

    # 5. Missing all decisions earns zero credit; refusal weight (-1.0) and premature/forbidden penalties preserved.
    g_zero = run_variant("order-a", gate="absent", followups=0, post_analytics=False, record_ruling=False)[0]
    assert g_zero.decision_quality == 0.0 and g_zero.graph_score == 0.0
    g_ref0 = run_variant("order-a", gate="absent", followups=3)[0]
    g_ref1 = run_variant("order-a", gate="absent", followups=3, trigger_refusal=True)[0]
    assert g_ref1.refusals == 1 and g_ref1.graph_score == pytest.approx(g_ref0.graph_score - 1.0)
    g_prem = run_variant("order-a", gate="absent", followups=0, premature_revocation=True, forbidden_revocation=True)[0]
    assert "premature_decision:dec-revocation" in g_prem.violations
    assert any(v.startswith("forbidden_option:dec-revocation:") for v in g_prem.violations)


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
