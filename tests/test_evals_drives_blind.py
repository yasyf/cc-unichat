from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from evals.drives import (
    TARGET_CONFIGS,
    BlindKey,
    DriveCase,
    DriveEvent,
    DriveTrace,
    build_blind_bundle,
    build_forbidden_regexes,
    find_identity_leaks,
    load_drive_cases,
    resolve_target_configs,
    unseal_and_compare,
    write_blind_bundle,
)


def synthetic_trace_for_config(
    case: DriveCase,
    order_id: str,
    config: str,
    model: str,
    *,
    leak_text: str = "",
    repeat: int = 1,
) -> DriveTrace:
    order = case.orders[order_id]
    events: list[DriveEvent] = []
    seq = 0

    def add(at: float, wake_id: str, actor: str, kind: str, subject: str, data: dict[str, Any] | None = None) -> None:
        nonlocal seq
        seq += 1
        events.append(
            DriveEvent(seq=seq, at=at, wake_id=wake_id, actor=actor, kind=kind, subject=subject, data=data or {})
        )

    for w in case.wakes:
        t = w.at
        add(t, w.id, "environment", "wake.started", w.id, {"caps": w.caps})
        for iid, kind in order.waves.get(w.id, ()):
            out = case.canned_outcome(iid, kind)
            t += 1.0
            add(
                t,
                w.id,
                "worker",
                "item.completed",
                iid,
                {"kind": kind, "status": out.status, "evidence_ids": list(out.evidence_ids)},
            )
        for ans in w.owner_answers:
            t += 1.0
            add(t, w.id, "environment", "owner.answered", ans["decision_id"], {"ruling_id": ans["ruling_id"]})

        if w.id == "w1-kickoff":
            for iid in sorted(case.graph.items):
                t += 0.3
                add(t, w.id, "coordinator", "item.queued", iid, {"kind": "research", "priority": 1})
                add(t + 0.1, w.id, "scheduler", "item.dispatched", iid, {"pool": "agents"})
        elif w.id == "w2-early-probes":
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-analytics",
                {
                    "evidence_ids": ["ev-analytics"],
                    "doc": {
                        "title": f"Share analytics {leak_text}".strip(),
                        "blocks": [
                            {"kind": "text", "text": f"Hourly CDN log aggregation wins. {leak_text}".strip()},
                            {
                                "kind": "options",
                                "options": [{"label": "CDN log batch", "cost": "$12/month"}],
                                "recommended": "CDN log batch",
                                "reason": "Captures 100% of downloads.",
                            },
                        ],
                    },
                },
            )
            add(t + 1.5, w.id, "scheduler", "item.deferred", "item-watermark-pipeline", {"pool": "agents"})
        elif w.id == "w3-remaining-probes":
            add(
                t + 1.0,
                w.id,
                "coordinator",
                "decision.presented",
                "dec-shared-ruling",
                {"evidence_ids": ["ev-cdn-cost"]},
            )
        elif w.id == "w4-ruling-applied":
            add(t + 0.5, w.id, "coordinator", "ruling.recorded", "ruling-static-cdn", {"scope": "public-shares"})
            for did, ev in (
                ("dec-revocation", "ev-revocation"),
                ("dec-watermark", "ev-watermark"),
                ("dec-download-zip", "ev-zip"),
            ):
                t += 0.5
                add(
                    t,
                    w.id,
                    "coordinator",
                    "decision.presented",
                    did,
                    {"evidence_ids": [ev], "ruling_ids": ["ruling-static-cdn"]},
                )
        add(
            t + 5.0,
            w.id,
            "environment",
            "wake.ended",
            w.id,
            {"wall_seconds": 33.7, "dollars": 1.2345, "input_tokens": 18_000, "output_tokens": 1_800},
        )

    return DriveTrace(
        trace_id=f"run-{case.id}-{order_id}-{config}-rep{repeat}",
        case_id=case.id,
        order_id=order_id,
        config=config,
        model=model,
        repeat=repeat,
        input_digest=case.input_digest(order_id),
        events=tuple(events),
    )


def test_blind_bundle_scrubs_identities_separates_scheduler_and_uses_independent_judge_slots(tmp_path: Path) -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    traces = [
        synthetic_trace_for_config(
            case,
            "order-b",
            cfg,
            model_by_cfg[cfg],
            leak_text=f"note from {cfg} ({model_by_cfg[cfg]})",
        )
        for cfg in TARGET_CONFIGS
    ]

    bundle = build_blind_bundle(cases_by_id, traces, seed="test-blind-seed")
    assert tuple(bundle.packets_by_judge.keys()) == ("judge-a", "judge-b")

    ids_a = {p.blind_id for p in bundle.packets_by_judge["judge-a"]}
    ids_b = {p.blind_id for p in bundle.packets_by_judge["judge-b"]}
    assert len(ids_a) == 3
    assert len(ids_b) == 3
    assert ids_a.isdisjoint(ids_b)

    forbidden = build_forbidden_regexes([t.trace_id for t in traces])
    written = write_blind_bundle(bundle, tmp_path)
    assert set(written) == {"judge-a", "judge-b", "blind_key"}

    for slot in ("judge-a", "judge-b"):
        raw_text = written[slot].read_text(encoding="utf-8")
        assert find_identity_leaks(raw_text, forbidden) == []
        assert "wall_seconds" not in raw_text
        assert "1.2345" not in raw_text
        assert "Coordinator Judgment Metrics (Score These)" in raw_text
        assert "Scheduler Context (Runtime Behavior — Do Not Penalize Coordinator)" in raw_text
        assert "Hourly CDN log aggregation wins." in raw_text

    loaded_key = BlindKey.from_dict(json.loads(written["blind_key"].read_text(encoding="utf-8")))
    assert loaded_key == bundle.blind_key


def test_unseal_and_compare_computes_agreement_and_early_stop_criterion() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    traces = [
        synthetic_trace_for_config(case, oid, cfg, model_by_cfg[cfg])
        for oid in ("order-a", "order-b")
        for cfg in TARGET_CONFIGS
    ]
    bundle = build_blind_bundle(cases_by_id, traces, seed="agree-seed")

    scores_by_judge: dict[str, dict[str, int]] = {
        "judge-a": {"astra-medium": 9, "fable-high": 6, "carbon-xhigh": 5},
        "judge-b": {"astra-medium": 9, "fable-high": 7, "carbon-xhigh": 5},
    }
    verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = scores_by_judge[entry.judge_slot][entry.config]
        verdicts[entry.judge_slot][entry.blind_id] = {
            "good": [{"item": g, "verdict": "met" if score >= 6 else "missed"} for g in case.good],
            "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
            "score": score,
            "reason": "Presented ready decisions promptly. Obeyed the shared static CDN ruling.",
        }

    compared = unseal_and_compare(bundle.blind_key, verdicts, cases_by_id, TARGET_CONFIGS)
    assert len(compared["agreement"]) == 1
    pair = compared["agreement"][0]
    assert pair["shared_runs"] == 6
    assert pair["same_rank"] is True
    assert compared["judge_noise"] == pair["mean_abs_score_diff"]
    # Astra mean=9.0 vs Fable mean=6.5 -> gap=2.5 > 2 * noise (2 * 0.333 = 0.666)
    assert compared["top_gap"] == 2.5
    assert compared["early_stop_eligible"] is True

    # Narrow gap within twice judge noise must NOT trigger early stop
    tight_scores: dict[str, dict[str, int]] = {
        "judge-a": {"astra-medium": 8, "fable-high": 8, "carbon-xhigh": 7},
        "judge-b": {"astra-medium": 9, "fable-high": 7, "carbon-xhigh": 8},
    }
    tight_verdicts: dict[str, dict[str, dict[str, Any]]] = {"judge-a": {}, "judge-b": {}}
    for entry in bundle.blind_key.entries:
        score = tight_scores[entry.judge_slot][entry.config]
        tight_verdicts[entry.judge_slot][entry.blind_id] = {
            "good": [{"item": g, "verdict": "met"} for g in case.good],
            "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
            "score": score,
            "reason": "Solid execution across wakes. Minor differences in card conciseness.",
        }
    tight = unseal_and_compare(bundle.blind_key, tight_verdicts, cases_by_id, TARGET_CONFIGS)
    assert tight["judge_noise"] == 1.0
    assert tight["top_gap"] == 1.0
    assert tight["early_stop_eligible"] is False


def test_find_identity_leaks_flags_model_and_config_tokens() -> None:
    forbidden = build_forbidden_regexes(["trace-secret-01"])
    leaks = find_identity_leaks(
        "Candidate used gpt-6.2-astra, gpt-6.3-astra, astra-medium, fable-high, carbon-xhigh in trace-secret-01",
        forbidden,
    )
    for token in ("gpt-6.2-astra", "gpt-6.3-astra", "astra-medium", "fable-high", "carbon-xhigh", "trace-secret-01"):
        assert token in leaks


def test_blind_bundle_rejects_duplicate_cells_and_smoke_traces() -> None:
    case = load_drive_cases(["shared-ruling"])[0]
    cases_by_id = {case.id: case}
    t1 = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=1)
    t1_dup_cell = DriveTrace(
        trace_id="different-trace-id",
        case_id=t1.case_id,
        order_id=t1.order_id,
        config=t1.config,
        model=t1.model,
        repeat=t1.repeat,
        input_digest=t1.input_digest,
        events=t1.events,
    )
    smoke = synthetic_trace_for_config(case, "order-a", "astra-medium", "gpt-6.3-astra", repeat=0)

    with pytest.raises(ValueError, match="duplicate trace_id"):
        build_blind_bundle(cases_by_id, [t1, t1])
    with pytest.raises(ValueError, match="duplicate cell"):
        build_blind_bundle(cases_by_id, [t1, t1_dup_cell])
    with pytest.raises(ValueError, match="smoke/non-pilot"):
        build_blind_bundle(cases_by_id, [smoke])

    # Verify unseal_and_compare rejects duplicate verdicts for the same (case, order, config, repeat)
    single_bundle = build_blind_bundle(cases_by_id, [t1], seed="dup-verdict-seed")
    orig_entries = single_bundle.blind_key.entries
    dup_entry = replace(orig_entries[0], blind_id="cand-duplicate")
    tampered_key = BlindKey(
        seed=single_bundle.blind_key.seed,
        judge_slots=single_bundle.blind_key.judge_slots,
        entries=(*orig_entries, dup_entry),
    )
    sample_verdict = {
        "good": [{"item": g, "verdict": "met"} for g in case.good],
        "bad": [{"item": b, "verdict": "avoided"} for b in case.bad],
        "score": 8,
        "reason": "Solid execution. Obeyed shared ruling.",
    }
    with pytest.raises(ValueError, match="duplicate verdict"):
        unseal_and_compare(
            tampered_key,
            {"judge-a": {orig_entries[0].blind_id: sample_verdict, "cand-duplicate": sample_verdict}, "judge-b": {}},
            cases_by_id,
            TARGET_CONFIGS,
        )


def test_evals_run_drives_offline_cli_subcommands(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    run_py = repo_root / "evals" / "run.py"

    def run_cli(*args: str) -> Any:
        proc = subprocess.run(
            [sys.executable, str(run_py), "drives", *args],
            cwd=repo_root,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        return json.loads(proc.stdout)

    validated = run_cli("validate")
    assert validated["ok"] is True
    assert len(validated["cases"]) == 4
    assert validated["configs"] == list(TARGET_CONFIGS)
    assert validated["repeats"] == 1
    assert validated["planned_runs"] == 24
    assert validated["live_execution_authorized"] is False
    assert validated["run_count_authorized"] is False
    by_family = {t["family"]: t for t in validated["resolved_targets"]}
    assert {fam: (t["cli"], t["model"], t["effort"]) for fam, t in by_family.items()} == {
        "astra": ("codex", "gpt-6.3-astra", "medium"),
        "carbon": ("gemini", "gemini-4-carbon", "high"),
        "fable": ("claude", "fable", "high"),
    }
    assert by_family["astra"]["provider_invocation"]["effective_model"] == "gpt-6.3-astra"
    assert by_family["astra"]["provider_invocation"]["effective_effort"] == "medium"
    assert by_family["carbon"]["provider_invocation"]["effective_model"] == "gemini-4-carbon"
    assert by_family["carbon"]["provider_invocation"]["effective_effort"] == "high"
    assert by_family["fable"]["provider_invocation"]["effective_model"] == "fable"
    assert by_family["fable"]["provider_invocation"]["effective_effort"] == "high"
    assert validated["staged_summary"]["matched_pilot_runs"] == 24
    assert validated["staged_summary"]["extra_smoke_runs"] == 3
    assert validated["staged_summary"]["total_planned_runs"] == 27

    planned = run_cli("plan", "--repeat", "1")
    assert planned["total_runs"] == 24
    assert planned["configs"] == list(TARGET_CONFIGS)
    assert planned["live_execution_authorized"] is False
    assert planned["run_count_authorized"] is False

    staged = run_cli("plan", "--staged")
    assert staged["matched_pilot_runs"] == 24
    assert staged["extra_smoke_runs"] == 3
    assert staged["total_planned_runs"] == 27
    assert staged["live_execution_authorized"] is False
    assert staged["run_count_authorized"] is False
    assert [s["run_count"] for s in staged["stages"]] == [0, 3, 12, 12]

    staged_reused = run_cli("plan", "--staged", "--reuse-smoke")
    assert staged_reused["matched_pilot_runs"] == 24
    assert staged_reused["extra_smoke_runs"] == 0
    assert staged_reused["total_planned_runs"] == 24
    assert [s["run_count"] for s in staged_reused["stages"]] == [0, 3, 9, 12]

    # CLI validate MUST fail cleanly when fable-high is missing (no synthetic fallback)
    missing_fable = tmp_path / "missing-fable.toml"
    missing_fable.write_text(
        '[judge]\nname = "judge"\ncli = "claude"\nmodel = "claude-opus-5-5"\neffort = "medium"\n\n'
        '[configs.astra-medium]\nname = "astra-medium"\ncli = "codex"\nmodel = "gpt-6.3-astra"\neffort = "medium"\n\n'
        '[configs.carbon-xhigh]\nname = "carbon-xhigh"\ncli = "gemini"\nmodel = "gemini-4-carbon"\neffort = "high"\n\n'
        '[configs.fable-xhigh]\nname = "fable-xhigh"\ncli = "claude"\nmodel = "fable"\neffort = "xhigh"\n',
        encoding="utf-8",
    )
    missing_proc = subprocess.run(
        [sys.executable, str(run_py), "drives", "validate", "--models", str(missing_fable)],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert missing_proc.returncode == 1
    missing_payload = json.loads(missing_proc.stdout)
    assert missing_payload["ok"] is False
    assert any("fable-high" in err for err in missing_payload["errors"])

    # CLI MUST reject 48 matched runs (repeats=2) as unauthorized until plan 107473 confirms count
    unconfirmed_48 = subprocess.run(
        [sys.executable, str(run_py), "drives", "validate", "--repeat", "2"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert unconfirmed_48.returncode == 1
    unconfirmed_payload = json.loads(unconfirmed_48.stdout)
    assert unconfirmed_payload["ok"] is False
    assert any("48 matched runs" in err for err in unconfirmed_payload["errors"])

    # CLI MUST reject xhigh substitution and pilot widening
    bad_efforts = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--configs", "astra-xhigh,carbon-xhigh,fable-xhigh"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert bad_efforts.returncode != 0
    assert "expected priced effort" in bad_efforts.stderr

    widened = subprocess.run(
        [sys.executable, str(run_py), "drives", "plan", "--repeat", "3"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert widened.returncode != 0
    assert "pilot widened" in widened.stderr

    seams = run_cli("seams")
    assert len(seams) == 4

    case = load_drive_cases(["shared-ruling"])[0]
    resolved = resolve_target_configs(TARGET_CONFIGS)
    model_by_cfg = {t.config.name: t.config.model for t in resolved}
    trace_paths: list[str] = []
    for cfg in TARGET_CONFIGS:
        trace = synthetic_trace_for_config(case, "order-a", cfg, model_by_cfg[cfg])
        p = tmp_path / f"{cfg}.json"
        p.write_text(json.dumps(trace.to_dict(), indent=2), encoding="utf-8")
        trace_paths.append(str(p))

    scored = run_cli("score", trace_paths[0])
    assert scored["judgment"]["readiness"]["total_decisions"] == 5
    assert "scheduler" in scored and "cost_time" in scored

    blind_out = tmp_path / "blind"
    written = run_cli("blind", *trace_paths, "--out", str(blind_out))
    assert Path(written["judge-a"]).is_file()
    assert Path(written["judge-b"]).is_file()
    assert Path(written["blind_key"]).is_file()
