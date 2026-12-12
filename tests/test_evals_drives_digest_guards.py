from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals import run as eval_run
from evals.drives import (
    TARGET_CONFIGS,
    DriveCase,
    DriveEvent,
    DriveTrace,
    build_blind_bundle,
    build_forbidden_regexes,
    load_drive_cases,
    resolve_target_configs,
    score_trace,
)
from evals.drives import blind as drives_blind
from evals.drives.blind import render_anonymous_prompt


def make_minimal_valid_trace(
    case: DriveCase,
    order_id: str,
    *,
    config: str = "astra-medium",
    model: str = "gpt-6.3-astra",
    repeat: int | None = None,
    input_digest: Any | None = None,
    trace_id: str | None = None,
) -> DriveTrace:
    rep = (1 if order_id == "order-a" else 2) if repeat is None else repeat
    w = case.wakes[0]
    events = (
        DriveEvent(
            seq=1,
            at=w.at,
            wake_id=w.id,
            actor="environment",
            kind="wake.started",
            subject=w.id,
            data={"caps": w.caps},
        ),
        DriveEvent(
            seq=2,
            at=w.at + 1.0,
            wake_id=w.id,
            actor="environment",
            kind="wake.ended",
            subject=w.id,
            data={"wall_seconds": 5.0, "dollars": 0.05},
        ),
    )
    digest = case.input_digest(order_id) if input_digest is None else input_digest
    return DriveTrace(
        trace_id=trace_id or f"trace-{case.id}-{order_id}-{config}-rep{rep}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=rep,
        input_digest=digest,
        events=events,
    )


def make_three_arm_traces(
    case: DriveCase,
    order_id: str,
    *,
    repeat: int | None = None,
    digest_by_config: dict[str, Any] | None = None,
) -> list[DriveTrace]:
    resolved = resolve_target_configs(TARGET_CONFIGS)
    traces: list[DriveTrace] = []
    for target in resolved:
        cfg = target.config.name
        override = digest_by_config[cfg] if digest_by_config is not None and cfg in digest_by_config else None
        traces.append(
            make_minimal_valid_trace(
                case,
                order_id,
                config=cfg,
                model=target.config.model,
                repeat=repeat,
                input_digest=override,
            )
        )
    return traces


class VersionedPolicyCase(DriveCase):
    """Test subclass simulating future digest policy changes (e.g. v2, v3) without touching schema.py."""

    def __init__(self, base: DriveCase, prefix: str) -> None:
        object.__setattr__(self, "_policy_prefix", prefix)
        for field_name in base.__dataclass_fields__:
            object.__setattr__(self, field_name, getattr(base, field_name))

    def input_digest(self, order_id: str) -> str:
        prefix = object.__getattribute__(self, "_policy_prefix")
        base_digest = super().input_digest(order_id)
        return f"{prefix}{base_digest}"


class BrokenDigestCase(DriveCase):
    """Test subclass simulating a broken case.input_digest returning an empty/blank digest."""

    def __init__(self, base: DriveCase, returned_digest: Any) -> None:
        object.__setattr__(self, "_returned_digest", returned_digest)
        for field_name in base.__dataclass_fields__:
            object.__setattr__(self, field_name, getattr(base, field_name))

    def input_digest(self, order_id: str) -> str:
        return object.__getattribute__(self, "_returned_digest")


@pytest.mark.parametrize(
    "case_id",
    ["failed-check-scoped-hold", "mid-drive-correction", "shared-ruling", "twelve-questions"],
)
@pytest.mark.parametrize(("order_id", "repeat"), [("order-a", 1), ("order-b", 2)])
def test_valid_traces_pass_score_render_and_blind_bundle(case_id: str, order_id: str, repeat: int) -> None:
    case = load_drive_cases([case_id])[0]
    traces = make_three_arm_traces(case, order_id, repeat=repeat)

    metrics_by_trace = {t.trace_id: score_trace(case, t) for t in traces}
    for trace in traces:
        m = metrics_by_trace[trace.trace_id]
        assert m.trace_id == trace.trace_id
        assert m.case_id == case.id
        assert m.order_id == order_id

    forbidden = build_forbidden_regexes([t.trace_id for t in traces])
    prompt = render_anonymous_prompt(case, traces[0], metrics_by_trace[traces[0].trace_id], "cand-valid01", forbidden)
    assert "cand-valid01" in prompt
    assert f"- case: {case.id}" in prompt

    bundle_auto = build_blind_bundle({case.id: case}, traces, seed=f"valid-auto-{case_id}-{order_id}")
    bundle_pre = build_blind_bundle(
        {case.id: case},
        traces,
        metrics_by_trace=metrics_by_trace,
        seed=f"valid-pre-{case_id}-{order_id}",
    )
    assert len(bundle_auto.packets_by_judge["judge-a"]) == 3
    assert len(bundle_auto.packets_by_judge["judge-b"]) == 3
    assert len(bundle_pre.packets_by_judge["judge-a"]) == 3
    assert len(bundle_pre.packets_by_judge["judge-b"]) == 3


def test_missing_and_malformed_digests_rejected_before_scoring_or_rendering(monkeypatch: pytest.MonkeyPatch) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    valid_trace = make_minimal_valid_trace(case, "order-a")
    valid_metrics = score_trace(case, valid_trace)
    valid_digest = case.input_digest("order-a")
    forbidden = build_forbidden_regexes([valid_trace.trace_id])
    flipped = ("a" if valid_digest[0] != "a" else "b") + valid_digest[1:]

    bad_digests: list[tuple[Any, str]] = [
        ("", "missing input_digest"),
        ("   ", "missing input_digest"),
        ("\t\n", "missing input_digest"),
        (None, "missing input_digest"),
        (12345, "malformed input_digest"),
        (b"deadbeef", "malformed input_digest"),
        (["abc"], "malformed input_digest"),
        ("None", "input_digest mismatch"),
        ("abc123", "input_digest mismatch"),
        ("not-a-digest", "input_digest mismatch"),
        (f"sha256:{valid_digest}", "input_digest mismatch"),
        (f"v1:{valid_digest}", "input_digest mismatch"),
        (f"v2:{valid_digest}", "input_digest mismatch"),
        (f" {valid_digest}", "input_digest mismatch"),
        (f"{valid_digest}\n", "input_digest mismatch"),
        (valid_digest.upper(), "input_digest mismatch"),
        (valid_digest[:-1], "input_digest mismatch"),
        (f"{valid_digest}0", "input_digest mismatch"),
        (flipped, "input_digest mismatch"),
    ]

    def fail_if_called(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("entry guard did not fail before downstream work")

    monkeypatch.setattr(eval_run, "load_models", fail_if_called)

    for bad_digest, expected_pattern in bad_digests:
        bad_trace = replace(valid_trace, input_digest=bad_digest)
        with pytest.raises(ValueError, match=expected_pattern):
            score_trace(case, bad_trace)

    monkeypatch.setattr(drives_blind, "render_coordinator_actions", fail_if_called)
    monkeypatch.setattr(drives_blind, "score_trace", fail_if_called)

    for bad_digest, expected_pattern in bad_digests:
        bad_trace = replace(valid_trace, input_digest=bad_digest)
        with pytest.raises(ValueError, match=expected_pattern):
            render_anonymous_prompt(case, bad_trace, valid_metrics, "cand-bad", forbidden)
        with pytest.raises(ValueError, match=expected_pattern):
            build_blind_bundle({case.id: case}, [bad_trace], seed="bad-no-metrics")
        with pytest.raises(ValueError, match=expected_pattern):
            build_blind_bundle(
                {case.id: case},
                [bad_trace],
                metrics_by_trace={bad_trace.trace_id: valid_metrics},
                seed="bad-with-metrics",
            )


def test_stale_case_content_digests_are_rejected() -> None:
    case = load_drive_cases(["mid-drive-correction"])[0]
    original_trace = make_minimal_valid_trace(case, "order-a")
    original_metrics = score_trace(case, original_trace)
    forbidden = build_forbidden_regexes([original_trace.trace_id])

    mutated_brief_case = replace(case, initial_brief=case.initial_brief + "\nUpdated policy note.")
    first_wake = case.wakes[0]
    mutated_caps_case = replace(
        case,
        wakes=(replace(first_wake, caps={**first_wake.caps, "agents": first_wake.caps["agents"] + 1}), *case.wakes[1:]),
    )
    first_worker_key = next(iter(case.canned_workers))
    first_worker = case.canned_workers[first_worker_key]
    mutated_worker_case = replace(
        case,
        canned_workers={
            **case.canned_workers,
            first_worker_key: replace(first_worker, summary=first_worker.summary + "!"),
        },
    )

    for updated_case in (mutated_brief_case, mutated_caps_case, mutated_worker_case):
        assert updated_case.input_digest("order-a") != original_trace.input_digest
        with pytest.raises(ValueError, match="input_digest mismatch"):
            score_trace(updated_case, original_trace)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            render_anonymous_prompt(updated_case, original_trace, original_metrics, "cand-stale", forbidden)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle({updated_case.id: updated_case}, [original_trace], seed="stale-auto")
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle(
                {updated_case.id: updated_case},
                [original_trace],
                metrics_by_trace={original_trace.trace_id: original_metrics},
                seed="stale-pre",
            )


def test_no_hardcoded_digest_version_follows_trusted_case_policy() -> None:
    base_case = load_drive_cases(["shared-ruling"])[0]
    v2_case = VersionedPolicyCase(base_case, "v2:")
    v3_case = VersionedPolicyCase(base_case, "v3:policy-next:")

    v1_digest = base_case.input_digest("order-a")
    v2_digest = v2_case.input_digest("order-a")
    v3_digest = v3_case.input_digest("order-a")
    assert len({v1_digest, v2_digest, v3_digest}) == 3

    v1_trace = make_minimal_valid_trace(base_case, "order-a", input_digest=v1_digest)
    v2_trace = make_minimal_valid_trace(base_case, "order-a", input_digest=v2_digest)
    v3_trace = make_minimal_valid_trace(base_case, "order-a", input_digest=v3_digest)
    forbidden = build_forbidden_regexes([v1_trace.trace_id])

    # Under v2 policy: v2 passes, stale v1 and mismatched v3 fail
    v2_metrics = score_trace(v2_case, v2_trace)
    assert render_anonymous_prompt(v2_case, v2_trace, v2_metrics, "cand-v2", forbidden)
    assert len(build_blind_bundle({v2_case.id: v2_case}, [v2_trace], seed="v2-ok").packets_by_judge["judge-a"]) == 1
    for stale_or_wrong in (v1_trace, v3_trace):
        with pytest.raises(ValueError, match="input_digest mismatch"):
            score_trace(v2_case, stale_or_wrong)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            render_anonymous_prompt(v2_case, stale_or_wrong, v2_metrics, "cand-v2-bad", forbidden)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle(
                {v2_case.id: v2_case},
                [stale_or_wrong],
                metrics_by_trace={stale_or_wrong.trace_id: v2_metrics},
                seed="v2-bad",
            )

    # Under v3 successor policy: v3 passes, stale v2 and v1 fail
    v3_metrics = score_trace(v3_case, v3_trace)
    assert render_anonymous_prompt(v3_case, v3_trace, v3_metrics, "cand-v3", forbidden)
    assert len(build_blind_bundle({v3_case.id: v3_case}, [v3_trace], seed="v3-ok").packets_by_judge["judge-a"]) == 1
    for stale in (v1_trace, v2_trace):
        with pytest.raises(ValueError, match="input_digest mismatch"):
            score_trace(v3_case, stale)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            render_anonymous_prompt(v3_case, stale, v3_metrics, "cand-v3-bad", forbidden)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle({v3_case.id: v3_case}, [stale], seed="v3-bad")

    # Broken trusted case returning empty/whitespace digest must never match an empty trace digest
    for broken_val in ("", "  ", None, f" {v1_digest}"):
        broken_case = BrokenDigestCase(base_case, broken_val)
        matching_bad_trace = make_minimal_valid_trace(base_case, "order-a", input_digest=broken_val)
        with pytest.raises(ValueError, match="produced invalid input_digest"):
            score_trace(broken_case, matching_bad_trace)
        with pytest.raises(ValueError, match="produced invalid input_digest"):
            render_anonymous_prompt(broken_case, matching_bad_trace, v2_metrics, "cand-broken", forbidden)
        with pytest.raises(ValueError, match="produced invalid input_digest"):
            build_blind_bundle({broken_case.id: broken_case}, [matching_bad_trace], seed="broken-case")


def test_wrong_order_and_wrong_case_digests_are_rejected() -> None:
    sr_case, tq_case = load_drive_cases(["shared-ruling", "twelve-questions"])
    valid_sr_a = make_minimal_valid_trace(sr_case, "order-a", repeat=1)
    valid_metrics = score_trace(sr_case, valid_sr_a)
    forbidden = build_forbidden_regexes([valid_sr_a.trace_id])

    # Wrong order digest: order-a trace carries order-b digest, and order-b trace carries order-a digest
    wrong_order_a = make_minimal_valid_trace(sr_case, "order-a", repeat=1, input_digest=sr_case.input_digest("order-b"))
    wrong_order_b = make_minimal_valid_trace(sr_case, "order-b", repeat=2, input_digest=sr_case.input_digest("order-a"))
    for bad in (wrong_order_a, wrong_order_b):
        with pytest.raises(ValueError, match="input_digest mismatch"):
            score_trace(sr_case, bad)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            render_anonymous_prompt(sr_case, bad, valid_metrics, "cand-wo", forbidden)
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle({sr_case.id: sr_case}, [bad], seed="wo-auto")
        with pytest.raises(ValueError, match="input_digest mismatch"):
            build_blind_bundle(
                {sr_case.id: sr_case}, [bad], metrics_by_trace={bad.trace_id: valid_metrics}, seed="wo-pre"
            )

    # Unknown order_id raises ValueError (not KeyError)
    unknown_order = replace(valid_sr_a, order_id="order-c")
    with pytest.raises(ValueError, match="order_id 'order-c' is not in case"):
        score_trace(sr_case, unknown_order)
    with pytest.raises(ValueError, match="order_id 'order-c' is not in case"):
        render_anonymous_prompt(sr_case, unknown_order, valid_metrics, "cand-unk-ord", forbidden)

    # Wrong case digest: shared-ruling trace carries twelve-questions digest
    wrong_case_digest = make_minimal_valid_trace(
        sr_case, "order-a", repeat=1, input_digest=tq_case.input_digest("order-a")
    )
    with pytest.raises(ValueError, match="input_digest mismatch"):
        score_trace(sr_case, wrong_case_digest)
    with pytest.raises(ValueError, match="input_digest mismatch"):
        render_anonymous_prompt(sr_case, wrong_case_digest, valid_metrics, "cand-wc", forbidden)
    with pytest.raises(ValueError, match="input_digest mismatch"):
        build_blind_bundle({sr_case.id: sr_case, tq_case.id: tq_case}, [wrong_case_digest], seed="wc-auto")
    with pytest.raises(ValueError, match="input_digest mismatch"):
        build_blind_bundle(
            {sr_case.id: sr_case, tq_case.id: tq_case},
            [wrong_case_digest],
            metrics_by_trace={wrong_case_digest.trace_id: valid_metrics},
            seed="wc-pre",
        )

    # Mismatched case object / miskeyed cases_by_id / missing case_id
    with pytest.raises(ValueError, match="does not match case"):
        score_trace(tq_case, valid_sr_a)
    with pytest.raises(ValueError, match="does not match case"):
        render_anonymous_prompt(tq_case, valid_sr_a, valid_metrics, "cand-mis-case", forbidden)
    with pytest.raises(ValueError, match="does not match case"):
        build_blind_bundle({sr_case.id: tq_case}, [valid_sr_a], seed="miskeyed-cases")
    with pytest.raises(ValueError, match="unknown case_id"):
        build_blind_bundle({tq_case.id: tq_case}, [valid_sr_a], seed="missing-case")


def test_all_arms_equally_wrong_is_rejected_before_scoring_or_packets(monkeypatch: pytest.MonkeyPatch) -> None:
    sr_case, tq_case = load_drive_cases(["shared-ruling", "twelve-questions"])
    good_traces = make_three_arm_traces(sr_case, "order-a", repeat=1)
    pre_metrics = {t.trace_id: score_trace(sr_case, t) for t in good_traces}

    stale_case = replace(sr_case, initial_brief=sr_case.initial_brief + " (older)")
    shared_wrong_digests: list[tuple[Any, str]] = [
        (stale_case.input_digest("order-a"), "input_digest mismatch"),
        (sr_case.input_digest("order-b"), "input_digest mismatch"),
        (tq_case.input_digest("order-a"), "input_digest mismatch"),
        (f"v2:{sr_case.input_digest('order-a')}", "input_digest mismatch"),
        ("all-arms-same-malformed-digest", "input_digest mismatch"),
        ("", "missing input_digest"),
    ]

    def fail_if_called(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("build_blind_bundle must reject all-arms-wrong cohort before scoring or rendering")

    monkeypatch.setattr(drives_blind, "score_trace", fail_if_called)
    monkeypatch.setattr(drives_blind, "render_anonymous_prompt", fail_if_called)

    for shared_bad, pattern in shared_wrong_digests:
        all_bad_traces = [replace(t, input_digest=shared_bad) for t in good_traces]
        assert len({t.input_digest for t in all_bad_traces}) == 1
        with pytest.raises(ValueError, match=pattern):
            build_blind_bundle({sr_case.id: sr_case}, all_bad_traces, seed="all-wrong-auto")
        with pytest.raises(ValueError, match=pattern):
            build_blind_bundle(
                {sr_case.id: sr_case},
                all_bad_traces,
                metrics_by_trace=pre_metrics,
                seed="all-wrong-pre",
            )


@pytest.mark.parametrize("bad_index", [0, 1, 2])
def test_one_bad_arm_among_valid_arms_fails_before_scoring_any_arm(
    bad_index: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    sr_case, tq_case = load_drive_cases(["shared-ruling", "twelve-questions"])
    good_traces = make_three_arm_traces(sr_case, "order-a", repeat=1)
    pre_metrics = {t.trace_id: score_trace(sr_case, t) for t in good_traces}

    score_calls: list[str] = []
    render_calls: list[str] = []

    def spy_score(case: DriveCase, trace: DriveTrace, **kwargs: Any) -> Any:
        score_calls.append(trace.trace_id)
        return score_trace(case, trace, **kwargs)

    def spy_render(*args: Any, **kwargs: Any) -> Any:
        render_calls.append(str(args[1].trace_id))
        raise AssertionError("render_anonymous_prompt must not run when one arm has a bad digest")

    monkeypatch.setattr(drives_blind, "score_trace", spy_score)
    monkeypatch.setattr(drives_blind, "render_anonymous_prompt", spy_render)

    for bad_digest, pattern in (
        ("", "missing input_digest"),
        ("malformed-arm-digest", "input_digest mismatch"),
        (sr_case.input_digest("order-b"), "input_digest mismatch"),
        (tq_case.input_digest("order-a"), "input_digest mismatch"),
    ):
        mixed = list(good_traces)
        mixed[bad_index] = replace(mixed[bad_index], input_digest=bad_digest)
        with pytest.raises(ValueError, match=pattern):
            build_blind_bundle({sr_case.id: sr_case}, mixed, seed=f"one-bad-{bad_index}-auto")
        with pytest.raises(ValueError, match=pattern):
            build_blind_bundle(
                {sr_case.id: sr_case},
                mixed,
                metrics_by_trace=pre_metrics,
                seed=f"one-bad-{bad_index}-pre",
            )

    assert score_calls == []
    assert render_calls == []


def test_cli_drives_score_and_blind_reject_bad_digests_without_writing_outputs(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    run_py = repo_root / "evals" / "run.py"
    case = load_drive_cases(["shared-ruling"])[0]
    valid_traces = make_three_arm_traces(case, "order-a", repeat=1)

    def run_cli(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(run_py), "drives", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    # Valid trace succeeds for score and blind
    valid_paths: list[str] = []
    for trace in valid_traces:
        p = tmp_path / f"valid-{trace.config}.json"
        p.write_text(json.dumps(trace.to_dict(), indent=2), encoding="utf-8")
        valid_paths.append(str(p))

    ok_score = run_cli("score", valid_paths[0])
    assert ok_score.returncode == 0
    assert json.loads(ok_score.stdout)["case_id"] == case.id

    ok_out = tmp_path / "blind-ok"
    ok_blind = run_cli("blind", *valid_paths, "--out", str(ok_out))
    assert ok_blind.returncode == 0
    assert (ok_out / "judge-a-packets.json").is_file()
    assert (ok_out / "judge-b-packets.json").is_file()
    assert (ok_out / "sealed-blind-key.json").is_file()

    # Missing key, null value, empty string, and wrong-order digest all fail score and blind with zero files written
    bad_payloads: list[tuple[str, dict[str, Any]]] = []
    base_dict = valid_traces[0].to_dict()
    no_key = dict(base_dict)
    no_key.pop("input_digest")
    bad_payloads.append(("missing-key", no_key))
    bad_payloads.append(("null-digest", {**base_dict, "input_digest": None}))
    bad_payloads.append(("empty-digest", {**base_dict, "input_digest": ""}))
    bad_payloads.append(("wrong-order", {**base_dict, "input_digest": case.input_digest("order-b")}))

    for label, payload in bad_payloads:
        bad_path = tmp_path / f"bad-{label}.json"
        bad_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        res_score = run_cli("score", str(bad_path))
        assert res_score.returncode != 0
        assert res_score.stdout.strip() == ""

        bad_out = tmp_path / f"blind-{label}"
        res_blind = run_cli("blind", str(bad_path), valid_paths[1], valid_paths[2], "--out", str(bad_out))
        assert res_blind.returncode != 0
        assert res_blind.stdout.strip() == ""
        assert not bad_out.exists()
