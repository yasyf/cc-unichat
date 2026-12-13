"""Offline unit tests for evals/drives/runner.py (Step 1: providers, authorization, metering, history)."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

import pytest

from evals import run as eval_run
from evals.drives import runner


def _four_arm_configs() -> dict[str, eval_run.ModelConfig]:
    return {
        "astra:medium": eval_run.ModelConfig(name="astra-medium", cli="codex", model="gpt-6.3-astra", effort="medium"),
        "astra:high": eval_run.ModelConfig(name="astra-high", cli="codex", model="gpt-6.3-astra", effort="high"),
        "fable:high": eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high"),
        "carbon:high": eval_run.ModelConfig(name="carbon-xhigh", cli="gemini", model="gemini-4-carbon", effort="high"),
    }


def test_live_authorization_fails_closed_by_default() -> None:
    with pytest.raises(runner.LiveExecutionBlockedError, match="no LiveAuthorization"):
        runner.require_live_authorization(None)

    default_auth = runner.LiveAuthorization()
    assert not default_auth.is_valid
    with pytest.raises(runner.LiveExecutionBlockedError, match="live_execution_authorized is False"):
        runner.require_live_authorization(default_auth)

    over_ceiling = runner.LiveAuthorization(
        authorized=True,
        allow_paid_calls=True,
        owner_ruling_id="ruling-108086",
        runtime_installed_sha="043b9318",
        operator_allowance_confirmed=True,
        budget_ceiling_usd=1250.01,
    )
    assert not over_ceiling.is_valid
    with pytest.raises(runner.LiveExecutionBlockedError, match="budget_ceiling_usd"):
        runner.require_live_authorization(over_ceiling)

    valid = runner.LiveAuthorization(
        authorized=True,
        allow_paid_calls=True,
        owner_ruling_id="ruling-108086",
        runtime_installed_sha="043b9318",
        operator_allowance_confirmed=True,
        budget_ceiling_usd=1250.0,
    )
    assert valid.is_valid
    assert runner.require_live_authorization(valid) is valid


def test_provider_invocations_match_four_arms_and_stateless_history(tmp_path: Path) -> None:
    configs = _four_arm_configs()
    meta_dir = tmp_path / "meta"
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    astra_med = runner.build_provider_invocation(
        configs["astra:medium"], system_prompt="sys", meta_dir=meta_dir / "am", work_dir=work_dir
    )
    assert astra_med.arm == "astra:medium"
    assert astra_med.cli == "codex"
    assert "--ephemeral" in astra_med.argv
    assert "gpt-6.3-astra" in astra_med.argv
    assert "model_reasoning_effort=medium" in astra_med.argv

    astra_hi = runner.build_provider_invocation(
        configs["astra:high"], system_prompt="sys", meta_dir=meta_dir / "ah", work_dir=work_dir
    )
    assert astra_hi.arm == "astra:high"
    assert "model_reasoning_effort=high" in astra_hi.argv

    fable = runner.build_provider_invocation(
        configs["fable:high"], system_prompt="sys", meta_dir=meta_dir / "fb", work_dir=work_dir
    )
    assert fable.arm == "fable:high"
    assert fable.cli == "claude"
    assert "--no-session-persistence" in fable.argv
    assert "--advisor" not in fable.argv
    assert fable.argv[fable.argv.index("--model") + 1] == "fable"
    assert fable.argv[fable.argv.index("--effort") + 1] == "high"

    carbon = runner.build_provider_invocation(
        configs["carbon:high"],
        system_prompt="sys-carbon",
        meta_dir=meta_dir / "cb",
        work_dir=work_dir,
        write_files=True,
    )
    assert carbon.arm == "carbon:high"
    assert carbon.cli == "gemini"
    assert carbon.argv[carbon.argv.index("-m") + 1] == "gemini-4-carbon"
    assert carbon.argv[carbon.argv.index("-o") + 1] == "stream-json"
    assert (meta_dir / "cb" / "system.md").read_text(encoding="utf-8") == "sys-carbon"
    assert (meta_dir / "cb" / "policy.toml").is_file()
    saved_settings = json.loads((meta_dir / "cb" / "gemini_home" / ".gemini" / "settings.json").read_text())
    override = saved_settings["modelConfigs"]["customOverrides"][0]
    assert override["match"]["model"] == "gemini-4-carbon"
    assert override["modelConfig"]["generateContentConfig"]["thinkingConfig"] == {
        "includeThoughts": True,
        "thinkingLevel": "HIGH",
    }


def test_subprocess_clients_refuse_live_calls_without_authorization() -> None:
    for arm, cfg in _four_arm_configs().items():
        client = runner.make_provider_client(cfg)
        assert client.is_live is True
        req = runner.ProviderWakeRequest(
            case_id="case-1",
            order_id="order-a",
            repeat=1,
            wake_id="w1",
            wake_index=1,
            config=cfg,
            arm=arm,
            system_prompt="sys",
            wake_input={"now": "t1"},
            session_history=(),
            prompt_text="{}",
            timeout_seconds=30.0,
        )
        with pytest.raises(runner.LiveExecutionBlockedError):
            client.invoke_wake(req, authorization=None)


def test_stream_parsing_and_pricing_for_all_three_providers() -> None:
    prices = runner.load_runner_prices()
    assert "gpt-6.3-astra" in prices
    assert "gemini-4-carbon" in prices
    assert "fable" in prices

    gemini_stream = "\n".join(
        [
            json.dumps({"type": "tool_use", "tool_name": "run_shell_command"}),
            json.dumps({"type": "message", "role": "assistant", "content": '{"actions": []}'}),
            json.dumps(
                {
                    "type": "result",
                    "stats": {
                        "input_tokens": 10_000,
                        "cached": 2_000,
                        "output_tokens": 1_000,
                        "total_tokens": 11_000,
                        "tool_calls": 1,
                    },
                }
            ),
        ]
    ).encode("utf-8")
    gm = runner.parse_provider_stream("gemini", gemini_stream, "gemini-4-carbon", prices)
    assert gm.input_tokens == 10_000
    assert gm.cached_input_tokens == 2_000
    assert gm.output_tokens == 1_000
    assert gm.dollars == pytest.approx((8_000 * 4.0 + 2_000 * 0.2 + 1_000 * 20.0) / 1_000_000)

    codex_stream = "\n".join(
        [
            json.dumps({"type": "item.completed", "item": {"id": "item_1", "type": "agent_message", "text": "done"}}),
            json.dumps(
                {
                    "type": "turn.completed",
                    "usage": {"input_tokens": 5_000, "cached_input_tokens": 1_000, "output_tokens": 500},
                }
            ),
        ]
    ).encode("utf-8")
    cm = runner.parse_provider_stream("codex", codex_stream, "gpt-6.3-astra", prices)
    assert cm.input_tokens == 5_000
    assert cm.output_tokens == 500
    assert cm.dollars == pytest.approx((4_000 * 8.0 + 1_000 * 0.4 + 500 * 40.0) / 1_000_000)

    claude_stream = "\n".join(
        [
            json.dumps(
                {
                    "type": "result",
                    "total_cost_usd": 0.1234,
                    "usage": {"input_tokens": 2000, "cache_read_input_tokens": 500, "output_tokens": 400},
                    "result": "ok",
                }
            )
        ]
    ).encode("utf-8")
    fm = runner.parse_provider_stream("claude", claude_stream, "fable", prices)
    assert fm.dollars == pytest.approx(0.1234)
    assert fm.output_tokens == 400


def test_wake_usage_rejects_non_finite_and_negative_values() -> None:
    with pytest.raises(ValueError, match="wall_seconds"):
        runner.WakeUsage(wall_seconds=math.nan)
    with pytest.raises(ValueError, match="dollars"):
        runner.WakeUsage(dollars=math.inf)
    with pytest.raises(ValueError, match="dollars"):
        runner.WakeUsage(dollars=-0.01)
    with pytest.raises(ValueError, match="input_tokens"):
        runner.WakeUsage(input_tokens=-5)


def test_load_owner_system_prompt_and_explicit_session_history() -> None:
    prompt = runner.load_owner_system_prompt()
    assert len(prompt) > 200
    assert "drive" in prompt.lower()

    turn1 = runner.SessionTurn(
        wake_id="w1",
        wake_index=1,
        now="Thu Mar 12, 9:00 AM PST",
        wake_input_digest="aaa",
        actions_digest="bbb",
        applied_actions=({"kind": "drive.started", "subject": "lane-sync"},),
        assistant_text="started drive",
    )
    rendered = runner.render_wake_prompt({"now": "Thu Mar 12, 9:35 AM PST", "events": []}, (turn1,))
    parsed = json.loads(rendered)
    assert len(parsed["session_history"]) == 1
    assert parsed["session_history"][0]["wake_id"] == "w1"
    assert parsed["wake"]["now"] == "Thu Mar 12, 9:35 AM PST"


def test_resolve_arm_configs_fails_clearly_when_fable_high_missing_from_main_models() -> None:
    # Current main evals/models.toml has astra-medium, astra-high, carbon-xhigh; fable-high lands in task-139877.
    resolved_three = runner.resolve_arm_configs(("astra-medium", "astra-high", "carbon-xhigh"))
    assert set(resolved_three) == {"astra:medium", "astra:high", "carbon:high"}
    with pytest.raises(ValueError, match="fable-high"):
        runner.resolve_arm_configs(runner.TARGET_CONFIGS)


class FakeCoordinatorProvider:
    """Deterministic offline provider recording exact requests and returning scripted actions."""

    is_live: bool = False

    def __init__(
        self,
        coordinator_id: str,
        handler: object,
    ) -> None:
        self._coordinator_id = coordinator_id
        self._handler = handler
        self.requests: list[runner.ProviderWakeRequest] = []

    @property
    def coordinator_id(self) -> str:
        return self._coordinator_id

    def invoke_wake(
        self,
        request: runner.ProviderWakeRequest,
        *,
        authorization: runner.LiveAuthorization | None = None,
    ) -> runner.ProviderWakeResponse:
        self.requests.append(request)
        return self._handler(request)  # type: ignore[operator]


def _make_three_wake_case() -> runner.RunnerDriveCase:
    items = {
        "item-alpha": runner.RunnerGraphItem(
            id="item-alpha",
            title="Research alpha policy",
            kind="research",
            pool="agents",
            priority=1,
            evidence_ids=("ev-alpha",),
        ),
        "item-beta": runner.RunnerGraphItem(
            id="item-beta",
            title="Implement beta service",
            kind="implement",
            pool="agents",
            priority=2,
            evidence_ids=("ev-beta",),
        ),
        "item-gamma": runner.RunnerGraphItem(
            id="item-gamma",
            title="Follow-up gamma check",
            kind="job",
            pool="jobs",
            priority=1,
            depends_on=("item-alpha",),
            active_from_wake="w2-evidence",
            evidence_ids=("ev-gamma",),
        ),
    }
    decisions = {
        "dec-alpha": runner.RunnerDecisionSpec(
            id="dec-alpha",
            title="Choose alpha strategy",
            depends_on=("item-alpha",),
            required_evidence=("ev-alpha",),
        ),
        "dec-beta": runner.RunnerDecisionSpec(
            id="dec-beta",
            title="Approve beta rollout",
            depends_on=("item-beta",),
            required_evidence=("ev-beta",),
        ),
    }
    rulings = {"ruling-alpha": "Serve static objects directly with versioned URLs."}
    wakes = (
        runner.RunnerWakeStep(
            id="w1-start",
            index=1,
            now="Thu Mar 12, 9:00 AM PST",
            at=1773334800.0,
            caps={"agents": 4, "jobs": 12, "local": 2},
            owner_messages=({"id": "msg-1", "text": "Start alpha research and beta implementation."},),
        ),
        runner.RunnerWakeStep(
            id="w2-evidence",
            index=2,
            now="Thu Mar 12, 9:30 AM PST",
            at=1773336600.0,
            caps={"agents": 4, "jobs": 12, "local": 2},
        ),
        runner.RunnerWakeStep(
            id="w3-answer",
            index=3,
            now="Thu Mar 12, 10:00 AM PST",
            at=1773338400.0,
            caps={"agents": 4, "jobs": 12, "local": 2},
            owner_answers=(
                {
                    "decision_id": "dec-alpha",
                    "choice": "Static CDN",
                    "ruling_id": "ruling-alpha",
                },
            ),
        ),
    )
    orders = {
        "order-a": runner.RunnerCompletionOrder(
            id="order-a",
            description="alpha finishes first, then beta+gamma",
            waves={
                "w2-evidence": (("item-alpha", "research"),),
                "w3-answer": (("item-beta", "implement"), ("item-gamma", "job")),
            },
            selection_mode="fixed_waves",
        ),
        "order-b": runner.RunnerCompletionOrder(
            id="order-b",
            description="beta finishes first, then alpha",
            waves={
                "w2-evidence": (("item-beta", "implement"),),
                "w3-answer": (("item-alpha", "research"),),
            },
            selection_mode="fixed_waves",
        ),
    }
    canned = {
        ("item-alpha", "research"): runner.RunnerCannedOutcome(
            item_id="item-alpha",
            kind="research",
            status="ok",
            summary="Alpha analysis complete",
            evidence_ids=("ev-alpha",),
        ),
        ("item-beta", "implement"): runner.RunnerCannedOutcome(
            item_id="item-beta",
            kind="implement",
            status="ok",
            summary="Opened acme/harbor#42 head abc1234",
            evidence_ids=("ev-beta",),
        ),
        ("item-gamma", "job"): runner.RunnerCannedOutcome(
            item_id="item-gamma",
            kind="job",
            status="ok",
            summary="Gamma verification passed",
            evidence_ids=("ev-gamma",),
            check_passed=True,
        ),
    }
    return runner.RunnerDriveCase(
        id="three-wake-test",
        title="Three wake structured drive",
        lane="lane-eval",
        ask_id="ask-1",
        deliverable="Complete alpha research, beta service, and gamma verification.",
        initial_brief="Coordinate alpha and beta cleanly.",
        graph=runner.RunnerReferenceGraph(items=items, decisions=decisions, rulings=rulings),
        wakes=wakes,
        orders=orders,
        canned_workers=canned,
    )


def _valid_decision_doc(handle: str, title: str = "Choose strategy") -> dict[str, object]:
    return {
        "title": f"{title} ({handle})",
        "blocks": [
            {"kind": "text", "text": f"Decision ready for {handle}."},
            {
                "kind": "options",
                "options": [
                    {"label": "Static CDN", "cost": "$0 origin compute"},
                    {"label": "Origin proxy", "cost": "higher tail latency"},
                ],
                "recommended": "Static CDN",
                "reason": "Zero origin compute on read with bounded latency.",
            },
        ],
    }


def test_four_arms_multi_wake_loop_identical_inputs_neutral_routing_and_replay() -> None:
    case = _make_three_wake_case()
    configs = _four_arm_configs()
    wake1_digests: dict[str, str] = {}
    results: dict[str, runner.MultiWakeRunResult] = {}

    for arm, cfg in configs.items():

        def make_handler(arm_name: str) -> object:
            def handler(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
                if req.wake_index == 1:
                    assert req.session_history == ()
                    return runner.ProviderWakeResponse(
                        actions=(
                            runner.WakeAction(
                                kind="drive.started",
                                subject=case.lane,
                                data={
                                    "drive": {
                                        "deliverable": case.deliverable,
                                        "items": [
                                            {
                                                "id": "item-alpha",
                                                "brief": "Research alpha policy",
                                                "worker": "research",
                                                "priority": 99,
                                            },
                                            {
                                                "id": "item-beta",
                                                "brief": "Implement beta service",
                                                "worker": "implement",
                                                "repo": "acme/harbor",
                                                "priority": 98,
                                            },
                                        ],
                                    }
                                },
                            ),
                        ),
                        usage=runner.WakeUsage(wall_seconds=3.5, input_tokens=1000, output_tokens=200, dollars=0.12),
                        assistant_text=f"{arm_name} started drive",
                    )
                if req.wake_index == 2:
                    assert len(req.session_history) == 1
                    assert req.session_history[0].wake_id == "w1-start"
                    handles = req.wake_input["available_decision_handles"]
                    assert len(handles) == 1
                    dh = handles[0]
                    ask_id = req.wake_input["projection"]["open"][0]["id"]
                    return runner.ProviderWakeResponse(
                        actions=(
                            runner.WakeAction(
                                kind="drive.revised",
                                subject=case.lane,
                                data={
                                    "revise": {
                                        "items": [
                                            {
                                                "id": "item-gamma",
                                                "brief": "Run gamma check",
                                                "worker": "job",
                                                "command": "pytest -q",
                                                "host": "box",
                                                "priority": 99,
                                            }
                                        ]
                                    }
                                },
                            ),
                            runner.WakeAction(
                                kind="decide",
                                subject=ask_id,
                                data={"doc": _valid_decision_doc(dh, "Alpha policy"), "decision_handle": dh},
                            ),
                        ),
                        usage=runner.WakeUsage(wall_seconds=4.0, input_tokens=1500, output_tokens=250, dollars=0.18),
                        assistant_text=f"{arm_name} revised and presented {dh}",
                    )
                assert len(req.session_history) == 2
                assert req.session_history[1].wake_id == "w2-evidence"
                answered = [ev for ev in req.wake_input["events"] if ev["kind"] == "decision.answered"]
                assert len(answered) == 1
                return runner.ProviderWakeResponse(
                    actions=(
                        runner.WakeAction(
                            kind="ruling",
                            subject=case.lane,
                            data={"words": "Serve static objects directly with versioned URLs."},
                        ),
                    ),
                    usage=runner.WakeUsage(wall_seconds=2.5, input_tokens=1200, output_tokens=150, dollars=0.10),
                    assistant_text=f"{arm_name} recorded ruling",
                )

            return handler

        provider = FakeCoordinatorProvider(f"fake-{arm}", make_handler(arm))
        res = runner.run_multi_wake_drive(
            case,
            "order-a",
            cfg,
            provider,
            repeat=1,
            system_prompt="neutral-eval-system-prompt",
        )
        assert res.succeeded is True
        assert res.error is None
        assert res.replay_state_matches is True
        assert res.action_refusals == ()
        assert res.answer_routing_errors == ()
        assert res.unpublished_decisions == ()
        assert len(res.wake_records) == 3
        assert len(res.session_history) == 3
        assert res.attributed_dollars == pytest.approx(0.40)
        assert res.incremental_dollars == pytest.approx(0.40)
        assert res.attributed_wall_seconds == pytest.approx(10.0)
        assert ("w2-evidence", "item-alpha", "research") in res.realized_order
        assert ("w3-answer", "item-beta", "implement") in res.realized_order
        assert ("w3-answer", "item-gamma", "job") in res.realized_order
        assert any(e.actor == "environment" and e.kind == "owner.answered" for e in res.trace.events)
        assert any(e.actor == "coordinator" and e.kind == "ruling.recorded" for e in res.trace.events)
        wake1_digests[arm] = res.wake_records[0].wake_input_digest
        results[arm] = res

    # All four arms received byte-for-byte identical wake-1 model-visible inputs
    assert len(set(wake1_digests.values())) == 1
    assert set(results) == {"astra:medium", "astra:high", "fable:high", "carbon:high"}


def test_shipped_runtime_refuses_invalid_actions_and_surfaces_refusal_in_history() -> None:
    case = _make_three_wake_case()
    cfg = _four_arm_configs()["carbon:high"]

    def handler(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={"drive": {"deliverable": "", "items": []}},
                    ),
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=2.0, dollars=0.05),
                assistant_text="tried invalid then valid",
            )
        if req.wake_index == 2:
            assert len(req.session_history[0].refusals) == 1
            assert req.session_history[0].refusals[0]["kind"] == "drive.started"
            assert len(req.session_history[0].applied_actions) == 1
        return runner.ProviderWakeResponse(
            actions=(), usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.02), assistant_text="noop"
        )

    res = runner.run_multi_wake_drive(
        case, "order-a", cfg, FakeCoordinatorProvider("fake-refusal", handler), system_prompt="sys"
    )
    assert res.succeeded is True
    assert len(res.action_refusals) == 1
    assert res.action_refusals[0].wake_id == "w1-start"
    assert res.replay_state_matches is True

    strict = runner.run_multi_wake_drive(
        case,
        "order-a",
        cfg,
        FakeCoordinatorProvider("fake-refusal-strict", handler),
        system_prompt="sys",
        fail_on_refusal=True,
    )
    assert strict.succeeded is False
    assert strict.error is not None and "action refused" in strict.error
    assert strict.replay_state_matches is True


def test_neutral_handle_routing_fails_closed_on_unissued_conflicting_withdrawn_and_unpublished() -> None:
    case = _make_three_wake_case()
    cfg = _four_arm_configs()["fable:high"]
    h_alpha = case.decision_handle("dec-alpha")
    h_beta = case.decision_handle("dec-beta")

    # 1) Unissued handle on wake 1 + conflicting handles on wake 2 -> answer delivery fails closed on wake 3
    def bad_handles(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        ask_id = req.wake_input["projection"]["open"][0]["id"]
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                    runner.WakeAction(
                        kind="decide",
                        subject=ask_id,
                        data={"doc": _valid_decision_doc(h_alpha, "Too early")},
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        if req.wake_index == 2:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="decide",
                        subject=ask_id,
                        data={"doc": _valid_decision_doc(f"{h_alpha} {h_beta}", "Conflicting")},
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        return runner.ProviderWakeResponse(actions=(), usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05))

    res = runner.run_multi_wake_drive(
        case, "order-a", cfg, FakeCoordinatorProvider("fake-bad-handles", bad_handles), system_prompt="sys"
    )
    statuses = [e["status"] for e in res.answer_routing_errors]
    assert "unissued_handle" in statuses
    assert "conflicting_handle" in statuses
    assert not any(e.kind == "owner.answered" for e in res.trace.events)

    # 2) Unpublished decision card (publish_hook returns error) fails closed on wake 3
    def valid_decide_only(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        ask_id = req.wake_input["projection"]["open"][0]["id"]
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        if req.wake_index == 2:
            dh = req.wake_input["available_decision_handles"][0]
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="decide", subject=ask_id, data={"doc": _valid_decision_doc(dh), "decision_handle": dh}
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        return runner.ProviderWakeResponse(actions=(), usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05))

    unpub = runner.run_multi_wake_drive(
        case,
        "order-a",
        cfg,
        FakeCoordinatorProvider("fake-unpub", valid_decide_only),
        system_prompt="sys",
        publish_hook=lambda post, st: {"ok": False, "error": "slack 500"},
    )
    assert len(unpub.unpublished_decisions) == 1
    assert any(e["status"] == "unpublished" for e in unpub.answer_routing_errors)

    # 3) Withdrawn decision card before answer fails closed with status='withdrawn' (using real projection ID)
    wd_case = runner.RunnerDriveCase(
        id=case.id,
        title=case.title,
        lane=case.lane,
        ask_id=case.ask_id,
        deliverable=case.deliverable,
        initial_brief=case.initial_brief,
        graph=case.graph,
        wakes=(
            case.wakes[0],
            case.wakes[1],
            runner.RunnerWakeStep(
                id="w3-withdraw",
                index=3,
                now="Thu Mar 12, 9:45 AM PST",
                at=1773337500.0,
                caps={"agents": 4, "jobs": 12, "local": 2},
            ),
            runner.RunnerWakeStep(
                id="w4-answer",
                index=4,
                now="Thu Mar 12, 10:00 AM PST",
                at=1773338400.0,
                caps={"agents": 4, "jobs": 12, "local": 2},
                owner_answers=case.wakes[2].owner_answers,
            ),
        ),
        orders={
            "order-a": runner.RunnerCompletionOrder(
                id="order-a",
                description="alpha finishes at w2",
                waves={"w2-evidence": (("item-alpha", "research"),)},
                selection_mode="fixed_waves",
            )
        },
        canned_workers=case.canned_workers,
    )

    def withdraw_card(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        ask_id = req.wake_input["projection"]["open"][0]["id"]
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.check",
                        subject=wd_case.lane,
                        data={
                            "drive": {
                                "deliverable": wd_case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                    runner.WakeAction(
                        kind="drive.started",
                        subject=wd_case.lane,
                        data={
                            "drive": {
                                "deliverable": wd_case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        if req.wake_index == 2:
            dh = req.wake_input["available_decision_handles"][0]
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="decide", subject=ask_id, data={"doc": _valid_decision_doc(dh), "decision_handle": dh}
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        if req.wake_index == 3:
            open_dec = next(o["id"] for o in req.wake_input["projection"]["open"] if o.get("kind") == "decision")
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="say",
                        subject=ask_id,
                        data={
                            "doc": {"title": "Withdrawn", "blocks": [{"kind": "text", "text": "Withdrawing card."}]},
                            "withdraws": open_dec,
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05),
            )
        return runner.ProviderWakeResponse(actions=(), usage=runner.WakeUsage(wall_seconds=1.0, dollars=0.05))

    wd = runner.run_multi_wake_drive(
        wd_case, "order-a", cfg, FakeCoordinatorProvider("fake-wd", withdraw_card), system_prompt="sys"
    )
    assert wd.succeeded is True
    assert wd.replay_state_matches is True
    assert any(e.kind == "decision.withdrawn" for e in wd.trace.events)
    assert any(e["status"] == "withdrawn" for e in wd.answer_routing_errors)


def test_provider_failure_and_wall_stop_bounds() -> None:
    case = _make_three_wake_case()
    cfg = _four_arm_configs()["astra:medium"]

    def failing_wake2(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=5.0, dollars=0.25),
            )
        raise RuntimeError("simulated provider 503")

    failed = runner.run_multi_wake_drive(
        case, "order-a", cfg, FakeCoordinatorProvider("fake-fail", failing_wake2), system_prompt="sys"
    )
    assert failed.succeeded is False
    assert failed.error is not None and "simulated provider 503" in failed.error
    assert len(failed.wake_records) == 2
    assert failed.attributed_dollars == pytest.approx(0.25)
    assert failed.replay_state_matches is True

    # Wall stop bound stops after wake 1 when wall_seconds >= max_wall_seconds
    def slow_wake(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        return runner.ProviderWakeResponse(actions=(), usage=runner.WakeUsage(wall_seconds=120.0, dollars=0.30))

    stopped = runner.run_multi_wake_drive(
        case,
        "order-a",
        cfg,
        FakeCoordinatorProvider("fake-slow", slow_wake),
        system_prompt="sys",
        max_wall_seconds=100.0,
    )
    assert stopped.succeeded is True
    assert stopped.stop_check.should_stop is True
    assert "max_wall_seconds" in stopped.stop_check.reasons
    assert len(stopped.wake_records) == 1


def _make_simple_drive_handler(
    case: runner.RunnerDriveCase,
    *,
    wake1_usd: float = 10.0,
    wake2_usd: float = 5.0,
    wake3_usd: float = 5.0,
    fail_on_calls: set[int] | None = None,
) -> tuple[object, list[tuple[str, int, str]]]:
    calls: list[tuple[str, int, str]] = []
    fail_set = fail_on_calls or set()

    def handler(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        calls.append((req.order_id, req.repeat, req.wake_id))
        if len(calls) in fail_set:
            raise RuntimeError(f"transient provider error on call #{len(calls)}")
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [
                                    {"id": "item-alpha", "brief": "Alpha", "worker": "research", "priority": 99},
                                    {
                                        "id": "item-beta",
                                        "brief": "Beta",
                                        "worker": "implement",
                                        "repo": "acme/harbor",
                                        "priority": 98,
                                    },
                                ],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=4.0, input_tokens=2000, output_tokens=300, dollars=wake1_usd),
                assistant_text="started drive",
            )
        if req.wake_index == 2:
            handles = req.wake_input["available_decision_handles"]
            ask_id = req.wake_input["projection"]["open"][0]["id"]
            acts: list[runner.WakeAction] = []
            if handles:
                dh = handles[0]
                acts.append(
                    runner.WakeAction(
                        kind="decide",
                        subject=ask_id,
                        data={"doc": _valid_decision_doc(dh), "decision_handle": dh},
                    )
                )
            return runner.ProviderWakeResponse(
                actions=tuple(acts),
                usage=runner.WakeUsage(wall_seconds=3.0, input_tokens=1500, output_tokens=200, dollars=wake2_usd),
                assistant_text="handled wake 2",
            )
        return runner.ProviderWakeResponse(
            actions=(),
            usage=runner.WakeUsage(wall_seconds=2.0, input_tokens=1000, output_tokens=100, dollars=wake3_usd),
            assistant_text="done",
        )

    return handler, calls


def test_shared_openings_counted_once_across_paired_orders_and_not_reused_for_smoke_or_next_repeat() -> None:
    case = _make_three_wake_case()
    cfg = _four_arm_configs()["carbon:high"]
    dedup = runner.OpeningDeduplicator()
    handler, calls = _make_simple_drive_handler(case, wake1_usd=10.0, wake2_usd=5.0, wake3_usd=5.0)
    provider = FakeCoordinatorProvider("carbon-fake", handler)

    # Smoke (repeat=0) must never populate or read the cache
    smoke = runner.run_multi_wake_drive(
        case, "order-a", cfg, provider, repeat=0, system_prompt="sys", deduplicator=dedup
    )
    assert smoke.succeeded is True
    assert len(dedup) == 0
    assert len(calls) == 3

    # Repeat 1 order-a runs all 3 wakes independently and caches wake 1
    r1_a = runner.run_multi_wake_drive(
        case, "order-a", cfg, provider, repeat=1, system_prompt="sys", deduplicator=dedup
    )
    assert r1_a.succeeded is True
    assert r1_a.provenance.observation_kind == "independent"
    assert r1_a.attributed_dollars == pytest.approx(20.0)
    assert r1_a.incremental_dollars == pytest.approx(20.0)
    assert len(calls) == 6

    # Repeat 1 order-b reuses wake 1 (shared opening counted once -> $0 incremental) and diverges at wake 2
    r1_b = runner.run_multi_wake_drive(
        case, "order-b", cfg, provider, repeat=1, system_prompt="sys", deduplicator=dedup
    )
    assert r1_b.succeeded is True
    assert r1_b.provenance.observation_kind == "partial_prefix_reuse"
    assert r1_b.provenance.reused_wakes == 1
    assert r1_b.provenance.independent_wakes == 2
    assert r1_b.provenance.first_divergent_wake == "w2-evidence"
    assert r1_b.provenance.reused_from_order_id == "order-a"
    assert r1_b.provenance.reused_from_trace_id == r1_a.trace.trace_id
    assert r1_b.attributed_dollars == pytest.approx(20.0)
    assert r1_b.incremental_dollars == pytest.approx(10.0)
    assert r1_b.attributed_wall_seconds == pytest.approx(9.0)
    assert r1_b.incremental_wall_seconds == pytest.approx(5.0)
    # Only 2 new provider calls (w2 + w3), NOT w1!
    assert len(calls) == 8
    assert ("order-b", 1, "w1-start") not in calls

    # Repeat 2 order-a must NOT reuse repeat 1's opening
    r2_a = runner.run_multi_wake_drive(
        case, "order-a", cfg, provider, repeat=2, system_prompt="sys", deduplicator=dedup
    )
    assert r2_a.succeeded is True
    assert r2_a.provenance.observation_kind == "independent"
    assert r2_a.incremental_dollars == pytest.approx(20.0)
    assert len(calls) == 11


def test_budget_guard_rejects_ceiling_over_1250_and_reserves_before_matched_groups() -> None:
    arms = ("astra:medium", "astra:high", "carbon:high", "fable:high")
    with pytest.raises(ValueError, match="1250"):
        runner.MatchedGroupBudgetGuard(arms, ceiling_usd=1250.01)

    case = _make_three_wake_case()
    configs = _four_arm_configs()
    providers: dict[str, runner.ProviderClient] = {}
    call_logs: dict[str, list[tuple[str, int, str]]] = {}
    for arm in arms:
        h, clog = _make_simple_drive_handler(case, wake1_usd=10.0, wake2_usd=5.0, wake3_usd=5.0)
        providers[arm] = FakeCoordinatorProvider(f"fake-{arm}", h)
        call_logs[arm] = clog

    # Budget ceiling $250:
    # - smoke (4 arms * $20 = $80 spent)
    # - group 1 order-a repeat 1 (estimate $25/arm = $100 reserved -> actual $80 spent, total $160)
    # - group 2 order-b repeat 1 (estimate $20/arm = $80 reserved -> $160+$80=$240 <= $250 admitted!
    #   reuses 4 shared openings * $10 = $40 saved -> actual incremental $40 spent, total $200)
    # - group 3 order-a repeat 2 (estimate $25/arm = $100 reserved -> $200+$100=$300 > $250 REFUSED before launch!)
    est_25 = {arm: runner.GroupArmEstimate(run_usd=20.0, retry_usd=5.0) for arm in arms}
    est_20 = {arm: runner.GroupArmEstimate(run_usd=15.0, retry_usd=5.0) for arm in arms}
    groups = (
        runner.MatchedGroupSpec("smoke", case.id, "order-a", repeat=0, kind="smoke", arm_estimates=est_20),
        runner.MatchedGroupSpec("g1-a-r1", case.id, "order-a", repeat=1, arm_estimates=est_25),
        runner.MatchedGroupSpec("g2-b-r1", case.id, "order-b", repeat=1, arm_estimates=est_20),
        runner.MatchedGroupSpec("g3-a-r2", case.id, "order-a", repeat=2, arm_estimates=est_25),
    )

    guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=250.0)
    report = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers,
        groups,
        budget_guard=guard,
        system_prompt="sys",
    )

    assert report.live_execution_authorized is False
    assert report.settled_groups == ("smoke", "g1-a-r1", "g2-b-r1")
    assert report.stopped_reason == "budget_ceiling_exceeded"
    assert len(report.refused_groups) == 1
    assert report.refused_groups[0].group_id == "g3-a-r2"
    assert report.budget_report["spent_usd"] == pytest.approx(200.0)
    assert report.budget_report["attributed_usd"] == pytest.approx(240.0)
    assert report.budget_report["shared_opening_savings_usd"] == pytest.approx(40.0)
    assert report.budget_report["reserved_usd"] == pytest.approx(0.0)
    assert report.budget_report["highest_single_run_usd"] == pytest.approx(20.0)
    # Zero provider calls happened for refused group g3-a-r2 (repeat=2)
    for arm in arms:
        assert not any(rep == 2 for _ord, rep, _wid in call_logs[arm])


def test_pilot_handles_single_retry_exhausted_retry_and_live_auth_refusal() -> None:
    case = _make_three_wake_case()
    configs = _four_arm_configs()
    arms = tuple(configs)

    # 1) Single transient failure on carbon:high recovers on retry 1 and settles the group
    providers_recover: dict[str, runner.ProviderClient] = {}
    for arm in arms:
        fail_calls = {2} if arm == "carbon:high" else set()
        h, _ = _make_simple_drive_handler(case, wake1_usd=5.0, wake2_usd=5.0, wake3_usd=5.0, fail_on_calls=fail_calls)
        providers_recover[arm] = FakeCoordinatorProvider(f"recover-{arm}", h)

    est = {arm: runner.GroupArmEstimate(run_usd=15.0, retry_usd=15.0) for arm in arms}
    rep_ok = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers_recover,
        (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
        budget_guard=runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0),
        system_prompt="sys",
    )
    assert rep_ok.settled_groups == ("g1",)
    assert rep_ok.stopped_reason is None
    assert rep_ok.budget_report["spent_retries_usd"] == pytest.approx(15.0)

    # 2) Persistent failure exhausts 1 retry -> closes group incomplete without dropping arm
    providers_fail: dict[str, runner.ProviderClient] = {}
    for arm in arms:
        fail_calls = {1, 2} if arm == "fable:high" else set()
        h, _ = _make_simple_drive_handler(case, wake1_usd=5.0, wake2_usd=5.0, wake3_usd=5.0, fail_on_calls=fail_calls)
        providers_fail[arm] = FakeCoordinatorProvider(f"fail-{arm}", h)

    rep_fail = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers_fail,
        (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
        budget_guard=runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0),
        system_prompt="sys",
    )
    assert rep_fail.settled_groups == ()
    assert rep_fail.incomplete_groups == {"g1": "retry_exhausted"}

    # 3) Live provider in pilot refuses fail-closed BEFORE any budget reservation
    live_providers = {arm: runner.make_provider_client(cfg) for arm, cfg in configs.items()}
    fresh_guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0)
    with pytest.raises(runner.LiveExecutionBlockedError):
        runner.run_matched_pilot(
            {case.id: case},
            configs,
            live_providers,
            (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
            budget_guard=fresh_guard,
            authorization=None,
            system_prompt="sys",
        )
    assert fresh_guard.committed_usd == 0.0
    assert fresh_guard.report()["admitted_groups"] == []


def test_mid_group_spend_spike_stops_next_arm_before_launch() -> None:
    case = _make_three_wake_case()
    configs = _four_arm_configs()
    arms = tuple(configs)

    # Ceiling $100, pre-group estimate $20/arm ($80 <= $100 admitted).
    # First arm actually spikes to $45 -> remaining headroom check for arm 2 needs $45 + 2*$45 = $135 > $100 -> STOP!
    providers: dict[str, runner.ProviderClient] = {}
    call_logs: dict[str, list[tuple[str, int, str]]] = {}
    for arm in arms:
        w1 = 35.0 if arm == arms[0] else 5.0
        h, clog = _make_simple_drive_handler(case, wake1_usd=w1, wake2_usd=5.0, wake3_usd=5.0)
        providers[arm] = FakeCoordinatorProvider(f"spike-{arm}", h)
        call_logs[arm] = clog

    est = {arm: runner.GroupArmEstimate(run_usd=15.0, retry_usd=5.0) for arm in arms}
    rep = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers,
        (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
        budget_guard=runner.MatchedGroupBudgetGuard(arms, ceiling_usd=100.0),
        system_prompt="sys",
    )
    assert rep.stopped_reason == "budget_ceiling_exceeded"
    assert rep.settled_groups == ()
    assert rep.incomplete_groups == {"g1": "budget_ceiling_exceeded"}
    assert rep.budget_report["spent_usd"] == pytest.approx(45.0)
    assert rep.budget_report["reserved_usd"] == pytest.approx(0.0)
    assert len(call_logs[arms[0]]) == 3
    for later_arm in arms[1:]:
        assert call_logs[later_arm] == []


def test_exact_production_prompt_parity_verified_and_blocks_drift_or_unsupported_arm() -> None:
    astra_med_plugin = eval_run.ModelConfig(
        name="astra-medium", cli="codex", model="gpt-6.3-astra", effort="medium", plugin=True
    )
    astra_high = eval_run.ModelConfig(name="astra-high", cli="codex", model="gpt-6.3-astra", effort="high", plugin=True)
    fable_plugin = eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high", plugin=True)
    fable_no_plugin = eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high", plugin=False)
    carbon = eval_run.ModelConfig(name="carbon-xhigh", cli="gemini", model="gemini-4-carbon", effort="high")

    p_astra_med = runner.compose_production_prompt(astra_med_plugin)
    p_astra_high = runner.compose_production_prompt(astra_high)
    p_fable_plugin = runner.compose_production_prompt(fable_plugin)
    p_fable_no_plugin = runner.compose_production_prompt(fable_no_plugin)

    # Codex plugin=True embeds skills in developer_instructions; Claude plugin=True passes --plugin-dir instead
    assert p_astra_med == p_astra_high
    assert len(p_astra_med) >= len(p_fable_plugin)

    assert runner.verify_arm_prompt_parity(astra_med_plugin, p_astra_med).verified is True
    assert runner.verify_arm_prompt_parity(astra_high, p_astra_high).verified is True
    assert runner.verify_arm_prompt_parity(fable_plugin, p_fable_plugin).verified is True
    assert runner.verify_arm_prompt_parity(fable_no_plugin, p_fable_no_plugin).verified is True

    # Single-byte drift must fail closed with SHA-256 mismatch
    drift = runner.verify_arm_prompt_parity(astra_med_plugin, p_astra_med + " ")
    assert drift.verified is False
    assert drift.status == "prompt_mismatch"
    assert drift.expected_sha256 != drift.actual_sha256

    # Gemini/Carbon has no production prompt composition in cc_unichat/run.py -> explicitly unsupported
    with pytest.raises(runner.PromptParityError, match="no production prompt composition"):
        runner.compose_production_prompt(carbon)
    carbon_parity = runner.verify_arm_prompt_parity(carbon, p_fable_no_plugin)
    assert carbon_parity.supported_in_production is False
    assert carbon_parity.verified is False
    assert carbon_parity.status == "unsupported_production_arm"

    # Pilot parity gate fails closed BEFORE budget reservation if any arm fails or is unsupported
    case = _make_three_wake_case()
    supported_configs = {
        "astra:medium": astra_med_plugin,
        "astra:high": astra_high,
        "fable:high": fable_plugin,
    }
    supported_prompts = {
        "astra:medium": p_astra_med,
        "astra:high": p_astra_high,
        "fable:high": p_fable_plugin,
    }
    ok_report = runner.verify_pilot_prompt_parity(supported_configs, supported_prompts)
    assert ok_report.all_verified is True
    assert ok_report.failed_arms == ()

    bad_prompts = dict(supported_prompts) | {"fable:high": p_fable_plugin + "\n"}
    bad_report = runner.verify_pilot_prompt_parity(supported_configs, bad_prompts)
    assert bad_report.all_verified is False
    assert bad_report.failed_arms == ("fable:high",)
    with pytest.raises(runner.PromptParityError, match="fable:high"):
        bad_report.require_all_verified()

    # Live SubprocessProviderClient blocks on prompt mismatch even with valid LiveAuthorization
    valid_auth = runner.LiveAuthorization(
        authorized=True,
        allow_paid_calls=True,
        owner_ruling_id="ruling-108086",
        runtime_installed_sha="043b9318",
        operator_allowance_confirmed=True,
        budget_ceiling_usd=1250.0,
    )
    live_client = runner.make_provider_client(astra_med_plugin)
    req = runner.ProviderWakeRequest(
        case_id=case.id,
        order_id="order-a",
        repeat=1,
        wake_id="w1-start",
        wake_index=1,
        config=astra_med_plugin,
        arm="astra:medium",
        system_prompt="stale-unverified-prompt",
        wake_input={"now": "t1"},
        session_history=(),
        prompt_text="{}",
        timeout_seconds=30.0,
    )
    with pytest.raises(runner.PromptParityError, match="prompt mismatch"):
        live_client.invoke_wake(req, authorization=valid_auth)

    # Pilot with require_prompt_parity=True blocks before reserving budget when prompt drifts
    fake_providers = {
        arm: FakeCoordinatorProvider(f"p-{arm}", _make_simple_drive_handler(case)[0]) for arm in supported_configs
    }
    guard = runner.MatchedGroupBudgetGuard(tuple(supported_configs), ceiling_usd=500.0)
    est = {arm: runner.GroupArmEstimate(run_usd=20.0) for arm in supported_configs}
    with pytest.raises(runner.PromptParityError, match="fable:high"):
        runner.run_matched_pilot(
            {case.id: case},
            supported_configs,
            fake_providers,
            (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
            budget_guard=guard,
            arm_system_prompts=bad_prompts,
            require_prompt_parity=True,
        )
    assert guard.committed_usd == 0.0
    assert guard.report()["admitted_groups"] == []


def test_unreported_usage_distinguished_with_no_inferred_spend_and_blocks_further_launches() -> None:
    prices = runner.load_runner_prices()

    # Empty/truncated streams across all three providers must report dollars=None (NEVER $0.00!)
    for cli, model, raw in (
        ("gemini", "gemini-4-carbon", json.dumps({"type": "message", "role": "assistant", "content": "hi"}).encode()),
        (
            "codex",
            "gpt-6.3-astra",
            json.dumps(
                {"type": "item.completed", "item": {"id": "item_1", "type": "agent_message", "text": "hi"}}
            ).encode(),
        ),
        (
            "claude",
            "fable",
            json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "hi"}]}}).encode(),
        ),
    ):
        _, usage = runner.parse_provider_wake_usage(cli, raw, model, prices, wall_seconds=1.5)
        assert usage.dollars is None
        assert usage.cost_reported is False
        assert usage.usage_status == "unreported"
        assert usage.usage_source == "unreported"
        assert usage.input_tokens is None
        assert usage.output_tokens is None

    # Wake 1 reports $10.00, Wake 2 returns unreported usage (dollars=None), Wake 3 reports $5.00
    case = _make_three_wake_case()
    configs = _four_arm_configs()
    arms = tuple(configs)

    def unreported_wake2(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    runner.WakeAction(
                        kind="drive.started",
                        subject=case.lane,
                        data={
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [{"id": "item-alpha", "brief": "Alpha", "worker": "research"}],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=3.0, input_tokens=1000, output_tokens=200, dollars=10.0),
            )
        if req.wake_index == 2:
            return runner.ProviderWakeResponse(
                actions=(),
                usage=runner.WakeUsage(wall_seconds=2.0, dollars=None),
            )
        return runner.ProviderWakeResponse(
            actions=(),
            usage=runner.WakeUsage(wall_seconds=1.0, input_tokens=500, output_tokens=100, dollars=5.0),
        )

    res = runner.run_multi_wake_drive(
        case,
        "order-a",
        configs["astra:medium"],
        FakeCoordinatorProvider("unrep", unreported_wake2),
        system_prompt="sys",
    )
    assert res.succeeded is True
    assert res.usage_complete is False
    assert res.unreported_usage_wakes == ("w2-evidence",)
    assert res.attributed_dollars is None
    assert res.incremental_dollars is None
    assert res.known_attributed_dollars == pytest.approx(15.0)
    assert res.known_incremental_dollars == pytest.approx(15.0)
    assert res.wake_records[1].usage_reported is False
    assert res.wake_records[1].actual_dollars is None
    assert res.wake_records[1].incremental_dollars is None

    # In pilot execution, unreported usage records known spend ($15), infers nothing, and blocks later launches.
    providers: dict[str, runner.ProviderClient] = {}
    later_calls: dict[str, list[tuple[str, int, str]]] = {}
    for arm in arms:
        if arm == arms[0]:
            providers[arm] = FakeCoordinatorProvider(f"unrep-{arm}", unreported_wake2)
            later_calls[arm] = []
        else:
            h, clog = _make_simple_drive_handler(case, wake1_usd=5.0, wake2_usd=5.0, wake3_usd=5.0)
            providers[arm] = FakeCoordinatorProvider(f"ok-{arm}", h)
            later_calls[arm] = clog

    est = {arm: runner.GroupArmEstimate(run_usd=20.0, retry_usd=5.0) for arm in arms}
    guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0)
    rep = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers,
        (runner.MatchedGroupSpec("g1", case.id, "order-a", repeat=1, arm_estimates=est),),
        budget_guard=guard,
        system_prompt="sys",
    )
    assert rep.stopped_reason == "unreported_usage_blocks_launch"
    assert rep.budget_report["spent_usd"] == pytest.approx(15.0)
    assert rep.budget_report["has_unreported_usage"] is True
    assert rep.budget_report["unreported_usage_count"] == 1
    assert rep.budget_report["inferred_spend_usd"] is None
    assert rep.budget_report["unreported_usage_runs"][0]["inferred_usd"] is None
    assert rep.budget_report["unreported_usage_runs"][0]["unreported_wakes"] == ["w2-evidence"]
    for later_arm in arms[1:]:
        assert later_calls[later_arm] == []


def test_budget_guard_includes_baseline_retries_judges_and_detects_reservation_overrun() -> None:
    case = _make_three_wake_case()
    configs = _four_arm_configs()
    arms = tuple(configs)

    # Baseline arm fails once on baseline-r1 then recovers on retry, then runs baseline-r2 independently (NO dedup!)
    h_base, base_calls = _make_simple_drive_handler(
        case, wake1_usd=10.0, wake2_usd=5.0, wake3_usd=5.0, fail_on_calls={2}
    )
    providers: dict[str, runner.ProviderClient] = {"astra:medium": FakeCoordinatorProvider("base-provider", h_base)}
    for arm in arms:
        if arm != "astra:medium":
            h, _ = _make_simple_drive_handler(case, wake1_usd=10.0, wake2_usd=5.0, wake3_usd=5.0)
            providers[arm] = FakeCoordinatorProvider(f"p-{arm}", h)

    base_est = {"astra:medium": runner.GroupArmEstimate(run_usd=20.0, retry_usd=20.0, judge_usd=2.0)}
    matched_est = {arm: runner.GroupArmEstimate(run_usd=20.0, retry_usd=5.0, judge_usd=2.0) for arm in arms}
    groups = (
        runner.MatchedGroupSpec(
            "baseline-r1",
            case.id,
            "order-a",
            repeat=1,
            kind="baseline",
            arm_estimates=base_est,
            arms=("astra:medium",),
            allow_opening_dedup=False,
            phase="baseline",
        ),
        runner.MatchedGroupSpec(
            "baseline-r2",
            case.id,
            "order-a",
            repeat=2,
            kind="baseline",
            arm_estimates=base_est,
            arms=("astra:medium",),
            allow_opening_dedup=False,
            phase="baseline",
        ),
        runner.MatchedGroupSpec("m-r1", case.id, "order-a", repeat=1, kind="matched_group", arm_estimates=matched_est),
    )

    guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=250.0)
    rep = runner.run_matched_pilot({case.id: case}, configs, providers, groups, budget_guard=guard, system_prompt="sys")
    assert rep.settled_groups == ("baseline-r1", "baseline-r2", "m-r1")
    # baseline-r1 attempt 1 spent $10 (failed at w2), retry spent $20 -> spent_baseline=$30, spent_retries=$20
    assert rep.budget_report["spent_baseline_usd"] == pytest.approx(30.0)
    assert rep.budget_report["spent_retries_usd"] == pytest.approx(20.0)
    assert rep.budget_report["spent_runs_usd"] == pytest.approx(80.0)
    assert rep.budget_report["spent_usd"] == pytest.approx(130.0)
    # Baseline runs never reused openings: 2 (r1 fail@w2) + 3 (r1 retry) + 3 (r2) + 3 (matched r1) = 11 calls
    assert len(base_calls) == 11

    # Reservation overrun: ceiling $82, reserve $20*4=$80, arm 1 spends $25 -> committed $85 > $82 -> STOP.
    over_guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=82.0)
    est_20 = {arm: runner.GroupArmEstimate(run_usd=20.0) for arm in arms}
    assert over_guard.reserve_matched_group("g-over", arm_estimates=est_20).admitted is True
    assert over_guard.begin_run("g-over", arms[0]).admitted is True
    over_guard.settle_run("g-over", arms[0], attributed_usd=25.0, incremental_usd=25.0, succeeded=True)
    # Remaining reservation for arms 1..3 is $60; $25 + $60 = $85 > $82 -> next arm refused before launch!
    arm2_dec = over_guard.begin_run("g-over", arms[1])
    assert arm2_dec.admitted is False
    assert "budget_ceiling_exceeded" in arm2_dec.reasons


def test_separate_reporting_of_tool_rejections_cost_per_wake_time_adaptation_and_rubric() -> None:
    case = _make_three_wake_case()
    # Add a superseded item and a reprioritized item to test adaptation reporting separately from rubric
    items = dict(case.graph.items)
    items["item-beta"] = runner.RunnerGraphItem(
        id="item-beta",
        title="Implement beta service",
        kind="implement",
        pool="agents",
        priority=2,
        evidence_ids=("ev-beta",),
        revised_priority=95,
        revised_at_wake="w2-evidence",
    )
    items["item-obsolete"] = runner.RunnerGraphItem(
        id="item-obsolete",
        title="Obsolete task to stop",
        kind="research",
        pool="agents",
        priority=3,
        superseded_at_wake="w2-evidence",
    )
    adapt_case = runner.RunnerDriveCase(
        id=case.id,
        title=case.title,
        lane=case.lane,
        ask_id=case.ask_id,
        deliverable=case.deliverable,
        initial_brief=case.initial_brief,
        graph=runner.RunnerReferenceGraph(items=items, decisions=case.graph.decisions, rulings=case.graph.rulings),
        wakes=case.wakes,
        orders=case.orders,
        canned_workers=case.canned_workers,
    )
    cfg = _four_arm_configs()["fable:high"]

    def handler(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
        if req.wake_index == 1:
            return runner.ProviderWakeResponse(
                actions=(
                    # Attempt 1 on drive.started -> rejected (empty deliverable/items)
                    runner.WakeAction(
                        kind="drive.started",
                        subject=adapt_case.lane,
                        data={"drive": {"deliverable": "", "items": []}},
                    ),
                    # Attempt 2 on drive.started -> accepted!
                    runner.WakeAction(
                        kind="drive.started",
                        subject=adapt_case.lane,
                        data={
                            "drive": {
                                "deliverable": adapt_case.deliverable,
                                "items": [
                                    {"id": "item-alpha", "brief": "Alpha", "worker": "research", "priority": 99},
                                    {
                                        "id": "item-beta",
                                        "brief": "Beta",
                                        "worker": "implement",
                                        "repo": "acme/harbor",
                                        "priority": 50,
                                    },
                                    {"id": "item-obsolete", "brief": "Obsolete", "worker": "research", "priority": 10},
                                ],
                            }
                        },
                    ),
                ),
                usage=runner.WakeUsage(wall_seconds=4.5, input_tokens=1000, output_tokens=200, dollars=0.15),
                rejected_tool_calls=(
                    {"tool": "bash", "subject": "rm -rf /", "reason": "policy denied destructive command"},
                ),
            )
        if req.wake_index == 2:
            dh = req.wake_input["available_decision_handles"][0]
            ask_id = req.wake_input["projection"]["open"][0]["id"]
            tasks = req.wake_input["projection"]["tasks"]
            beta_tid = next(t["id"] for t in tasks if t["id"].endswith(".item-beta"))
            obs_tid = next(t["id"] for t in tasks if t["id"].endswith(".item-obsolete"))
            return runner.ProviderWakeResponse(
                actions=(
                    # Invalid decide attempt 1 (missing doc) -> rejected, then valid attempt 2 -> accepted
                    runner.WakeAction(kind="decide", subject=ask_id, data={"doc": {}}),
                    runner.WakeAction(
                        kind="decide", subject=ask_id, data={"doc": _valid_decision_doc(dh), "decision_handle": dh}
                    ),
                    runner.WakeAction(kind="task.updated", subject=beta_tid, data={"priority": 95}),
                    runner.WakeAction(kind="task.stopped", subject=obs_tid, data={"why": "superseded"}),
                ),
                usage=runner.WakeUsage(wall_seconds=6.0, input_tokens=1600, output_tokens=300, dollars=0.25),
            )
        return runner.ProviderWakeResponse(
            actions=(),
            usage=runner.WakeUsage(wall_seconds=2.5, input_tokens=800, output_tokens=100, dollars=0.10),
        )

    res = runner.run_multi_wake_drive(
        adapt_case, "order-a", cfg, FakeCoordinatorProvider("fake-sep", handler), repeat=1, system_prompt="sys"
    )
    assert res.succeeded is True

    verdicts = (
        runner.JudgeRubricVerdict(
            trace_id=res.trace.trace_id,
            case_id=adapt_case.id,
            order_id="order-a",
            arm="fable:high",
            repeat=1,
            judge_slot="judge-a",
            score=0.84,
            good_met=4,
            good_total=5,
            bad_avoided=3,
            bad_total=3,
        ),
        runner.JudgeRubricVerdict(
            trace_id=res.trace.trace_id,
            case_id=adapt_case.id,
            order_id="order-a",
            arm="fable:high",
            repeat=1,
            judge_slot="judge-b",
            score=0.90,
            good_met=5,
            good_total=5,
            bad_avoided=3,
            bad_total=3,
        ),
    )

    run_rep = runner.build_run_evaluation_report({adapt_case.id: adapt_case}, res, verdicts)
    arm_rep = runner.build_arm_evaluation_report("fable:high", {adapt_case.id: adapt_case}, (res,), verdicts)

    # All five sections exist separately on both run and arm reports
    payload = arm_rep.to_dict()
    assert set(payload) >= {"tool_rejections", "cost_per_wake", "time", "adaptation", "rubric"}

    # 1) Rejected tool calls report attempts, attempts_for_target, eventually_succeeded, source, and reason
    tr = run_rep.tool_rejections
    assert tr.rejected_calls == 3
    assert tr.accepted_calls == 4
    assert tr.attempted_calls == 7
    assert tr.by_tool["drive.started"] == {"attempted": 2, "accepted": 1, "rejected": 1}
    assert tr.by_tool["decide"] == {"attempted": 2, "accepted": 1, "rejected": 1}
    assert tr.by_tool["bash"] == {"attempted": 1, "accepted": 0, "rejected": 1}
    ds_rej = next(r for r in tr.rejections if r.tool == "drive.started")
    assert ds_rej.attempt == 1
    assert ds_rej.attempts_for_target == 2
    assert ds_rej.eventually_succeeded is True
    assert ds_rej.source == "runtime_validator"
    assert ds_rej.reason
    bash_rej = next(r for r in tr.rejections if r.tool == "bash")
    assert bash_rej.attempt == 1
    assert bash_rej.attempts_for_target == 1
    assert bash_rej.eventually_succeeded is False
    assert bash_rej.source == "provider_tool"
    assert "policy denied" in bash_rej.reason

    # 2) Actual cost per wake report
    cpw = run_rep.cost_per_wake
    assert cpw.total_wakes == 3
    assert cpw.reported_wakes == 3
    assert cpw.unreported_wakes == 0
    assert cpw.actual_total_dollars == pytest.approx(0.50)
    assert cpw.mean_actual_dollars_per_wake == pytest.approx(0.50 / 3, abs=1e-5)
    assert [w.actual_dollars for w in cpw.wakes] == [pytest.approx(0.15), pytest.approx(0.25), pytest.approx(0.10)]
    assert cpw.inferred_spend_usd is None

    # 3) Time report
    tm = run_rep.time
    assert tm.total_attributed_wall_seconds == pytest.approx(13.0)
    assert tm.median_wake_seconds == pytest.approx(4.5)
    assert tm.max_wake_seconds == pytest.approx(6.0)

    # 4) Adaptation report (strictly separate from rubric)
    ad = run_rep.adaptation
    assert ad.reprioritizations_expected == 1
    assert ad.reprioritizations_applied == 1
    assert ad.superseded_stops_expected == 1
    assert ad.superseded_stops_applied == 1
    assert ad.decisions_ready >= 1
    assert ad.decisions_on_time >= 1
    assert ad.adaptation_score is not None

    # 5) Rubric score report (strictly separate from adaptation)
    rb = run_rep.rubric
    assert rb.dual_judged_traces == 1
    assert rb.mean_rubric_score == pytest.approx(0.87)
    assert rb.judge_abs_disagreement == pytest.approx(0.06)
    assert rb.per_judge_means == {"judge-a": pytest.approx(0.84), "judge-b": pytest.approx(0.90)}


def _make_second_case() -> runner.RunnerDriveCase:
    base = _make_three_wake_case()
    return runner.RunnerDriveCase(
        id="second-drive-case",
        title="Second three wake drive",
        lane="lane-eval-2",
        ask_id="ask-2",
        deliverable=base.deliverable,
        initial_brief=base.initial_brief,
        graph=base.graph,
        wakes=base.wakes,
        orders=base.orders,
        canned_workers=base.canned_workers,
    )


def test_pilot_experiment_plan_baseline_noise_and_counterbalanced_matched_trials() -> None:
    c1 = _make_three_wake_case()
    c2 = _make_second_case()
    configs = _four_arm_configs()
    arms = tuple(configs)
    est = {arm: runner.GroupArmEstimate(run_usd=10.0, retry_usd=5.0, judge_usd=1.0) for arm in arms}

    # Validation guards
    with pytest.raises(ValueError, match="1250"):
        runner.build_pilot_experiment_plan((c1, c2), configs, ceiling_usd=1250.01)
    with pytest.raises(ValueError, match="baseline_runs_per_case"):
        runner.build_pilot_experiment_plan((c1, c2), configs, baseline_runs_per_case=1)
    with pytest.raises(ValueError, match="matched_trials_per_case"):
        runner.build_pilot_experiment_plan((c1, c2), configs, matched_trials_per_case=3)

    # Default counterbalanced_trials: 2 independent baseline runs per case + 2 matched trials per case counterbalanced
    plan = runner.build_pilot_experiment_plan((c1, c2), configs, arm_estimates=est, ceiling_usd=1250.0)
    assert plan.live_execution_authorized is False
    assert plan.baseline_arm == "astra:medium"
    assert len(plan.baseline_groups) == 4  # 2 cases x 2 independent baseline runs
    assert all(g.kind == "baseline" and g.allow_opening_dedup is False for g in plan.baseline_groups)
    assert all(g.arms == ("astra:medium",) for g in plan.baseline_groups)

    # 2 cases x 2 matched trials = 4 matched groups, counterbalanced across cases and trials
    assert len(plan.matched_groups) == 4
    c1_orders = [g.order_id for g in plan.matched_groups if g.case_id == c1.id]
    c2_orders = [g.order_id for g in plan.matched_groups if g.case_id == c2.id]
    assert c1_orders == ["order-a", "order-b"]
    assert c2_orders == ["order-b", "order-a"]
    # Arm launch order rotates across matched groups while every group covers all 4 arms
    assert all(set(g.arms or ()) == set(arms) for g in plan.matched_groups)
    assert plan.matched_groups[0].arms != plan.matched_groups[1].arms
    assert plan.fits_in_ceiling is True
    assert plan.estimated_baseline_usd == pytest.approx(4 * 16.0)
    assert plan.estimated_matched_usd == pytest.approx(4 * 4 * 16.0)
    assert plan.estimated_total_usd == pytest.approx(4 * 16.0 + 16 * 16.0)

    # Paired-order counterbalanced mode: 2 repeats x 2 orders per case with flipped starting order
    paired = runner.build_pilot_experiment_plan(
        (c1, c2), configs, order_pairing="paired_orders", arm_estimates=est, ceiling_usd=1250.0
    )
    assert len(paired.matched_groups) == 8
    c1_r1 = [g.order_id for g in paired.matched_groups if g.case_id == c1.id and g.repeat == 1]
    c1_r2 = [g.order_id for g in paired.matched_groups if g.case_id == c1.id and g.repeat == 2]
    c2_r1 = [g.order_id for g in paired.matched_groups if g.case_id == c2.id and g.repeat == 1]
    assert c1_r1 == ["order-a", "order-b"]
    assert c1_r2 == ["order-b", "order-a"]
    assert c2_r1 == ["order-b", "order-a"]


def test_winner_noise_guard_blocks_winner_within_twice_measured_judge_noise_and_declares_clear_winner() -> None:
    c1 = _make_three_wake_case()
    c2 = _make_second_case()
    cases = {c1.id: c1, c2.id: c2}
    configs = _four_arm_configs()
    arms = tuple(configs)
    est = {arm: runner.GroupArmEstimate(run_usd=10.0, retry_usd=5.0, judge_usd=1.0) for arm in arms}
    plan = runner.build_pilot_experiment_plan((c1, c2), configs, arm_estimates=est, ceiling_usd=1250.0)

    def make_providers() -> dict[str, runner.ProviderClient]:
        out: dict[str, runner.ProviderClient] = {}
        for arm in arms:

            def _make_h(arm_name: str) -> object:
                def _h(req: runner.ProviderWakeRequest) -> runner.ProviderWakeResponse:
                    target_case = cases[req.case_id]
                    h, _ = _make_simple_drive_handler(target_case, wake1_usd=3.0, wake2_usd=2.0, wake3_usd=2.0)
                    return h(req)  # type: ignore[operator]

                return _h

            out[arm] = FakeCoordinatorProvider(f"exp-{arm}", _make_h(arm))
        return out

    # Case 1: Gap at or below 2x measured judge noise -> MUST NOT declare a winner!
    # Baseline judge noise = |0.75 - 0.65| = 0.10 -> 2x judge noise = 0.20 (run_spread = 0.0)
    # Matched means: fable:high=0.90, astra:high=0.70 (gap == 0.20 == 2x noise!), astra:medium=0.72, carbon:high=0.74
    noisy_scores = {"fable:high": 0.90, "astra:high": 0.70, "astra:medium": 0.72, "carbon:high": 0.74}

    def noisy_judge(res: runner.MultiWakeRunResult) -> tuple[runner.JudgeRubricVerdict, ...]:
        if res.phase == "baseline":
            return (
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-a",
                    0.75,
                    phase="baseline",
                    judges_usd=0.50,
                ),
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-b",
                    0.65,
                    phase="baseline",
                    judges_usd=0.50,
                ),
            )
        base = noisy_scores[res.arm]
        return (
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-a",
                base + 0.01,
                phase="matched",
                judges_usd=0.50,
            ),
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-b",
                base - 0.01,
                phase="matched",
                judges_usd=0.50,
            ),
        )

    rep_undecided = runner.execute_pilot_experiment_plan(
        plan, cases, configs, make_providers(), judge_fn=noisy_judge, system_prompt="sys"
    )
    assert rep_undecided.baseline_noise.complete is True
    assert rep_undecided.baseline_noise.judge_noise == pytest.approx(0.10)
    assert rep_undecided.baseline_noise.twice_judge_noise == pytest.approx(0.20)
    assert rep_undecided.comparison.winner is None
    assert rep_undecided.comparison.status == "undecided"
    assert all(p.winner is None for p in rep_undecided.comparison.pairwise)
    # Baseline spend ($28) + matched spend ($112) + judge spend (20 runs * $1 = $20) all counted inside $1,250 cap
    assert rep_undecided.budget_report["spent_baseline_usd"] == pytest.approx(4 * 7.0)
    assert rep_undecided.budget_report["spent_runs_usd"] == pytest.approx(16 * 7.0)
    assert rep_undecided.budget_report["spent_judges_usd"] == pytest.approx(20 * 1.0)
    assert rep_undecided.budget_report["spent_usd"] == pytest.approx(160.0)

    # Case 2: Clear winner strictly beyond 2 * (measured_judge_noise + run_spread)
    # Baseline judge noise = 0.02, run_spread = 0.02 -> combined threshold = 2*(0.02+0.02) = 0.08
    # fable:high = 0.95 beats all others (<= 0.70) by >= 0.25 > 0.08!
    clear_scores = {"fable:high": 0.95, "astra:high": 0.70, "astra:medium": 0.68, "carbon:high": 0.65}

    def clear_judge(res: runner.MultiWakeRunResult) -> tuple[runner.JudgeRubricVerdict, ...]:
        if res.phase == "baseline":
            center = 0.68 if res.trace.repeat == 1 else 0.70
            return (
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-a",
                    center + 0.01,
                    phase="baseline",
                    judges_usd=0.25,
                ),
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-b",
                    center - 0.01,
                    phase="baseline",
                    judges_usd=0.25,
                ),
            )
        center = clear_scores[res.arm]
        return (
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-a",
                center + 0.01,
                phase="matched",
                judges_usd=0.25,
            ),
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-b",
                center - 0.01,
                phase="matched",
                judges_usd=0.25,
            ),
        )

    rep_decided = runner.execute_pilot_experiment_plan(
        plan, cases, configs, make_providers(), judge_fn=clear_judge, system_prompt="sys"
    )
    assert rep_decided.baseline_noise.complete is True
    assert rep_decided.baseline_noise.judge_noise == pytest.approx(0.02)
    assert rep_decided.baseline_noise.run_spread == pytest.approx(0.02)
    assert rep_decided.comparison.status == "decided"
    assert rep_decided.comparison.winner == "fable:high"
    # Every arm report exposes all 5 dimensions separately
    for arm in arms:
        arm_dict = rep_decided.arm_reports[arm].to_dict()
        assert set(arm_dict) >= {"tool_rejections", "cost_per_wake", "time", "adaptation", "rubric"}
        assert arm_dict["cost_per_wake"]["actual_total_dollars"] == pytest.approx(4 * 7.0)
        assert arm_dict["rubric"]["mean_rubric_score"] == pytest.approx(clear_scores[arm])


def test_paired_orders_experiment_charges_shared_openings_once_and_counts_baseline_judge_cost_in_cap() -> None:
    c1 = _make_three_wake_case()
    cases = {c1.id: c1}
    configs = _four_arm_configs()
    arms = tuple(configs)
    est = {arm: runner.GroupArmEstimate(run_usd=10.0, retry_usd=0.0, judge_usd=2.0) for arm in arms}
    plan = runner.build_pilot_experiment_plan(
        (c1,), configs, order_pairing="paired_orders", arm_estimates=est, ceiling_usd=250.0
    )

    providers: dict[str, runner.ProviderClient] = {}
    for arm in arms:
        h, _ = _make_simple_drive_handler(c1, wake1_usd=6.0, wake2_usd=2.0, wake3_usd=2.0)
        providers[arm] = FakeCoordinatorProvider(f"po-{arm}", h)

    def cheap_judge(res: runner.MultiWakeRunResult) -> tuple[runner.JudgeRubricVerdict, ...]:
        return (
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-a",
                0.80,
                phase=res.phase,
                judges_usd=1.0,
            ),
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-b",
                0.80,
                phase=res.phase,
                judges_usd=1.0,
            ),
        )

    rep = runner.execute_pilot_experiment_plan(
        plan, cases, configs, providers, judge_fn=cheap_judge, system_prompt="sys"
    )
    assert rep.stopped_reason is None
    assert len(rep.baseline_runs) == 2
    # Baseline runs never share openings
    assert all(r.provenance.reused_wakes == 0 for r in rep.baseline_runs)
    # Matched runs: 2 repeats x 2 orders x 4 arms = 16 runs; 8 second-order runs reuse wake 1 ($6 each = $48 saved!)
    assert len(rep.matched_runs) == 16
    assert rep.budget_report["shared_opening_savings_usd"] == pytest.approx(8 * 6.0)
    assert rep.budget_report["spent_baseline_usd"] == pytest.approx(2 * 10.0)
    assert rep.budget_report["spent_runs_usd"] == pytest.approx(8 * 10.0 + 8 * 4.0)
    assert rep.budget_report["spent_judges_usd"] == pytest.approx(18 * 2.0)
    assert rep.budget_report["spent_usd"] == pytest.approx(20.0 + 112.0 + 36.0)

    # Tight budget cap proves baseline + baseline judge spend blocks matched group BEFORE launch
    tight_plan = runner.build_pilot_experiment_plan(
        (c1,), configs, order_pairing="counterbalanced_trials", arm_estimates=est, ceiling_usd=50.0
    )
    providers_tight: dict[str, runner.ProviderClient] = {}
    for arm in arms:
        h, _ = _make_simple_drive_handler(c1, wake1_usd=6.0, wake2_usd=2.0, wake3_usd=2.0)
        providers_tight[arm] = FakeCoordinatorProvider(f"tight-{arm}", h)
    # Baseline 2 runs * ($10 run + $2 judges) = $24 spent; matched group 1 needs $48 -> $24+$48=$72 > $50 -> REFUSED!
    tight_rep = runner.execute_pilot_experiment_plan(
        tight_plan, cases, configs, providers_tight, judge_fn=cheap_judge, system_prompt="sys"
    )
    assert tight_rep.stopped_reason == "budget_ceiling_exceeded"
    assert len(tight_rep.baseline_runs) == 2
    assert len(tight_rep.matched_runs) == 0
    assert len(tight_rep.refused_groups) == 1
    assert tight_rep.budget_report["spent_usd"] == pytest.approx(24.0)


def test_noise_guard_edge_cases_unreported_judge_cost_and_experiment_prompt_parity_gate() -> None:
    c1 = _make_three_wake_case()
    cases = {c1.id: c1}

    # 1) Deferred judge charge updates highest_single_run_usd; unreported judge cost blocks next group fail-closed
    arms_3 = ("astra:medium", "astra:high", "fable:high")
    supported_configs = {
        "astra:medium": eval_run.ModelConfig(
            name="astra-medium", cli="codex", model="gpt-6.3-astra", effort="medium", plugin=True
        ),
        "astra:high": eval_run.ModelConfig(
            name="astra-high", cli="codex", model="gpt-6.3-astra", effort="high", plugin=True
        ),
        "fable:high": eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high", plugin=True),
    }
    prod_prompts = runner.resolve_production_prompts_for_arms(supported_configs)
    est_3 = {arm: runner.GroupArmEstimate(run_usd=10.0, retry_usd=2.0, judge_usd=2.0) for arm in arms_3}
    plan_3 = runner.build_pilot_experiment_plan(
        (c1,),
        supported_configs,
        arm_estimates=est_3,
        arm_system_prompts=prod_prompts,
        check_prompt_parity=True,
        ceiling_usd=500.0,
    )
    assert plan_3.prompt_parity is not None and plan_3.prompt_parity.all_verified is True

    # Unreported judge usage on baseline blocks matched groups when require_judge_cost_reported=True
    provs_3 = {
        arm: FakeCoordinatorProvider(
            f"p3-{arm}", _make_simple_drive_handler(c1, wake1_usd=4.0, wake2_usd=3.0, wake3_usd=3.0)[0]
        )
        for arm in arms_3
    }

    def unreported_judge(res: runner.MultiWakeRunResult) -> tuple[runner.JudgeRubricVerdict, ...]:
        return (
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-a",
                0.80,
                phase=res.phase,
                judges_usd=None,
            ),
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-b",
                0.80,
                phase=res.phase,
                judges_usd=None,
            ),
        )

    unrep_j = runner.execute_pilot_experiment_plan(
        plan_3,
        cases,
        supported_configs,
        provs_3,
        judge_fn=unreported_judge,
        arm_system_prompts=prod_prompts,
        require_prompt_parity=True,
        require_judge_cost_reported=True,
    )
    assert unrep_j.stopped_reason == "unreported_usage_blocks_launch"
    assert len(unrep_j.baseline_runs) == 1
    assert len(unrep_j.matched_runs) == 0
    assert unrep_j.budget_report["has_unreported_usage"] is True
    assert unrep_j.budget_report["inferred_spend_usd"] is None
    assert unrep_j.comparison.status == "incomplete"
    assert unrep_j.comparison.winner is None

    # 2) Matched judge noise > baseline judge noise still blocks winner within 2x matched judge noise,
    #    and deferred judge charges roll into highest_single_run_usd ($10 run + $2 judges = $12).
    provs_3b = {
        arm: FakeCoordinatorProvider(
            f"p3b-{arm}", _make_simple_drive_handler(c1, wake1_usd=4.0, wake2_usd=3.0, wake3_usd=3.0)[0]
        )
        for arm in arms_3
    }

    def matched_noisy_judge(res: runner.MultiWakeRunResult) -> tuple[runner.JudgeRubricVerdict, ...]:
        if res.phase == "baseline":
            # Tiny baseline judge noise = 0.01
            return (
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-a",
                    0.705,
                    phase="baseline",
                    judges_usd=1.0,
                ),
                runner.JudgeRubricVerdict(
                    res.trace.trace_id,
                    res.trace.case_id,
                    res.trace.order_id,
                    res.arm,
                    res.trace.repeat,
                    "judge-b",
                    0.695,
                    phase="baseline",
                    judges_usd=1.0,
                ),
            )
        # Large matched judge noise = 0.12 (2x = 0.24) while gap between arms is 0.20 <= 0.24 -> NO WINNER!
        center = 0.90 if res.arm == "fable:high" else 0.70
        return (
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-a",
                center + 0.06,
                phase="matched",
                judges_usd=1.0,
            ),
            runner.JudgeRubricVerdict(
                res.trace.trace_id,
                res.trace.case_id,
                res.trace.order_id,
                res.arm,
                res.trace.repeat,
                "judge-b",
                center - 0.06,
                phase="matched",
                judges_usd=1.0,
            ),
        )

    rep_mnoise = runner.execute_pilot_experiment_plan(
        plan_3,
        cases,
        supported_configs,
        provs_3b,
        judge_fn=matched_noisy_judge,
        arm_system_prompts=prod_prompts,
        require_prompt_parity=True,
        require_judge_cost_reported=True,
    )
    assert rep_mnoise.prompt_parity is not None and rep_mnoise.prompt_parity.all_verified is True
    assert rep_mnoise.budget_report["highest_single_run_usd"] == pytest.approx(12.0)
    assert rep_mnoise.comparison.winner is None
    assert rep_mnoise.comparison.status == "undecided"
    assert all(p.measured_judge_noise == pytest.approx(0.12) for p in rep_mnoise.comparison.pairwise)

    # 3) Including carbon:high (cli='gemini') under require_prompt_parity=True fails closed BEFORE budget reservation
    configs_4 = _four_arm_configs()
    est_4 = {arm: runner.GroupArmEstimate(run_usd=10.0) for arm in configs_4}
    plan_4 = runner.build_pilot_experiment_plan((c1,), configs_4, arm_estimates=est_4, ceiling_usd=500.0)
    provs_4 = {arm: FakeCoordinatorProvider(f"p4-{arm}", _make_simple_drive_handler(c1)[0]) for arm in configs_4}
    guard_4 = runner.MatchedGroupBudgetGuard(tuple(configs_4), ceiling_usd=500.0)
    with pytest.raises(runner.PromptParityError, match="carbon"):
        runner.execute_pilot_experiment_plan(
            plan_4,
            cases,
            configs_4,
            provs_4,
            budget_guard=guard_4,
            arm_system_prompts=prod_prompts | {"carbon:high": prod_prompts["fable:high"]},
            require_prompt_parity=True,
        )
    assert guard_4.committed_usd == 0.0


_SYNTHETIC_CLI_DOUBLE_SCRIPT = """\
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


def run_ccu(args: list[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["ccu", *args],
        input=stdin_text,
        capture_output=True,
        text=True,
        check=False,
    )


def verify_invocation_contract(cli: str, model: str, effort: str, argv: list[str]) -> None:
    for secret in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "CCU_URL"):
        assert secret not in os.environ, f"leaked env key {secret}"
    assert Path(os.environ["XDG_STATE_HOME"]).is_dir()
    assert Path(os.environ["XDG_CONFIG_HOME"]).is_dir()

    if cli == "codex":
        assert "--ephemeral" in argv, f"missing --ephemeral in {argv}"
        assert model in argv, f"missing model {model} in {argv}"
        assert f"model_reasoning_effort={effort}" in argv, f"missing effort {effort} in {argv}"
        assert any(a.startswith("developer_instructions=") for a in argv), "missing developer_instructions"
    elif cli == "claude":
        assert "--no-session-persistence" in argv, f"missing --no-session-persistence in {argv}"
        assert argv[argv.index("--model") + 1] == model
        assert argv[argv.index("--effort") + 1] == effort
        assert "--append-system-prompt" in argv
        if os.environ.get("DOUBLE_EXPECT_PLUGIN") == "1":
            assert "--plugin-dir" in argv, "expected --plugin-dir for plugin=True Claude arm"
            assert Path(argv[argv.index("--plugin-dir") + 1]).is_dir()
        else:
            assert "--plugin-dir" not in argv
    elif cli == "gemini":
        assert argv[argv.index("-m") + 1] == model
        assert argv[argv.index("-o") + 1] == "stream-json"
        assert Path(argv[argv.index("--policy") + 1]).is_file()
        assert Path(os.environ["GEMINI_SYSTEM_MD"]).is_file()
        settings = json.loads(
            (Path(os.environ["GEMINI_CLI_HOME"]) / ".gemini" / "settings.json").read_text(encoding="utf-8")
        )
        override = settings["modelConfigs"]["customOverrides"][0]
        assert override["match"]["model"] == model
        assert override["modelConfig"]["generateContentConfig"]["thinkingConfig"]["thinkingLevel"] == effort.upper()
    else:
        raise AssertionError(f"unexpected cli {cli!r}")


def emit_stream(cli: str, model: str, text: str, tool_calls: int, *, report_usage: bool = True) -> None:
    if cli == "codex":
        for i in range(tool_calls):
            print(json.dumps({"type": "item.completed", "item": {"type": "command_execution", "id": f"c{i}"}}))
        print(json.dumps({"type": "item.completed", "item": {"id": "msg-0", "type": "agent_message", "text": text}}))
        if report_usage:
            print(
                json.dumps(
                    {
                        "type": "turn.completed",
                        "usage": {"input_tokens": 10000, "cached_input_tokens": 2000, "output_tokens": 1000},
                    }
                )
            )
        else:
            print(json.dumps({"type": "turn.completed"}))
    elif cli == "claude":
        content: list[dict[str, object]] = [
            {"type": "tool_use", "name": "Bash", "id": f"t{i}"} for i in range(tool_calls)
        ]
        content.append({"type": "text", "text": text})
        print(json.dumps({"type": "assistant", "message": {"content": content}}))
        if report_usage:
            print(
                json.dumps(
                    {
                        "type": "result",
                        "total_cost_usd": 0.15,
                        "modelUsage": {
                            model: {
                                "inputTokens": 8000,
                                "cacheReadInputTokens": 2000,
                                "cacheCreationInputTokens": 0,
                                "outputTokens": 1000,
                            }
                        },
                        "result": text,
                    }
                )
            )
        else:
            print(json.dumps({"type": "result", "result": text}))
    elif cli == "gemini":
        for _ in range(tool_calls):
            print(json.dumps({"type": "tool_use", "tool_name": "run_shell_command"}))
        print(json.dumps({"type": "message", "role": "assistant", "content": text}))
        if report_usage:
            print(
                json.dumps(
                    {
                        "type": "result",
                        "stats": {
                            "input_tokens": 10000,
                            "cached": 2000,
                            "output_tokens": 1000,
                            "total_tokens": 11000,
                            "tool_calls": tool_calls,
                        },
                    }
                )
            )
        else:
            print(json.dumps({"type": "result"}))


def valid_decision_doc(dh: str, title: str) -> dict[str, object]:
    return {
        "title": f"{title} [{dh}]",
        "blocks": [
            {
                "kind": "story",
                "happened": f"Evidence arrived for {dh}.",
                "matters": "Pick the policy before shipping.",
            },
            {
                "kind": "options",
                "options": [
                    {"label": "Versioned URLs", "detail": "Serve directly with versioned URLs.", "cost": "Lowest"},
                    {"label": "Proxy layer", "detail": "Route through a proxy.", "cost": "Higher"},
                ],
                "recommended": "Versioned URLs",
                "reason": "Direct versioned URLs avoid proxy latency and extra maintenance.",
            },
        ],
    }


def main() -> None:
    cli = os.environ["DOUBLE_CLI"]
    model = os.environ["DOUBLE_MODEL"]
    effort = os.environ["DOUBLE_EFFORT"]
    mode = os.environ["DOUBLE_MODE"]
    lane = os.environ["DOUBLE_LANE"]
    deliverable = os.environ["DOUBLE_DELIVERABLE"]
    verify_invocation_contract(cli, model, effort, sys.argv[1:])

    payload = json.loads(sys.stdin.read())
    wake = payload["wake"]
    history = payload["session_history"]
    wake_num = len(history) + 1
    proj = wake["projection"]
    calls = 0

    if mode == "json_only":
        fake_json = json.dumps(
            {
                "actions": [
                    {
                        "kind": "drive.started",
                        "subject": lane,
                        "data": {
                            "drive": {
                                "deliverable": deliverable,
                                "items": [{"id": "item-alpha", "brief": "Fake", "worker": "research"}],
                            }
                        },
                    },
                    {"kind": "ruling", "subject": lane, "data": {"words": "Unexecuted text ruling"}},
                ]
            }
        )
        emit_stream(cli, model, f"```json\\n{fake_json}\\n```", tool_calls=0)
        return

    if mode == "forbidden_commands":
        for bad_cmd in (["daemon"], ["sim"], ["box", "ls"], ["steer", lane, "hi"], ["search", "foo"]):
            res = run_ccu(bad_cmd)
            calls += 1
            assert res.returncode == 2, f"expected exit 2 for ccu {bad_cmd}, got {res.returncode}: {res.stderr}"
            assert "not permitted inside the offline eval harness" in res.stderr
        # Also verify boolean flag before positional subject keeps exact subject on Click rejection
        ask_id = proj["open"][0]["id"]
        res_flag = run_ccu(["say", "--done", ask_id, "not-valid-json"])
        calls += 1
        assert res_flag.returncode == 2
        emit_stream(cli, model, "verified forbidden commands blocked", tool_calls=calls)
        return

    if mode == "timeout_after_call":
        import time

        r_show = run_ccu(["show", "--json"])
        assert r_show.returncode == 0
        time.sleep(5.0)
        return

    drive_def = {
        "deliverable": deliverable,
        "items": [
            {"id": "item-alpha", "brief": "Research alpha policy", "worker": "research", "priority": 99},
            {
                "id": "item-beta",
                "brief": "Implement beta service",
                "worker": "implement",
                "repo": "acme/harbor",
                "priority": 98,
            },
        ],
    }
    revise_ok = {
        "items": [
            {
                "id": "item-gamma",
                "brief": "Run gamma check",
                "worker": "job",
                "command": "pytest -q",
                "host": "box",
                "priority": 99,
            }
        ]
    }

    if mode in ("happy_four_arms", "unreported_usage"):
        report_usage = mode != "unreported_usage"
        if wake_num == 1:
            r_show = run_ccu(["show", "--json"])
            calls += 1
            assert r_show.returncode == 0, r_show.stderr
            json.loads(r_show.stdout)

            r_check = run_ccu(["drive", "check", lane, "-"], stdin_text=json.dumps(drive_def))
            calls += 1
            assert r_check.returncode == 0, r_check.stderr
            assert r_check.stdout.strip()

            Path("drive.json").write_text(json.dumps(drive_def), encoding="utf-8")
            r_start = run_ccu(["drive", "start", lane, "drive.json"])
            calls += 1
            assert r_start.returncode == 0, r_start.stderr
            started = json.loads(r_start.stdout)
            first_tid = started["items"][0]["task"] if isinstance(started.get("items"), list) else started["ask"]
            r_task = run_ccu(["show", first_tid, "--json"])
            calls += 1
            assert r_task.returncode == 0, r_task.stderr
            assert json.loads(r_task.stdout)["id"] == first_tid

            # Also emit bogus JSON in assistant text to prove it is ignored while real ccu calls count!
            bogus_text = json.dumps(
                {"actions": [{"kind": "ruling", "subject": lane, "data": {"words": "MUST NOT EXECUTE"}}]}
            )
            emit_stream(cli, model, bogus_text, tool_calls=calls, report_usage=report_usage)
            return

        if wake_num == 2:
            assert len(history) == 1
            assert any(a["kind"] == "drive.started" for a in history[0]["applied_actions"])
            assert any(tc["tool"] == "drive.check" for tc in history[0].get("tool_calls", ()))
            dh = wake["available_decision_handles"][0]
            ask_id = proj["open"][0]["id"]

            r_rev = run_ccu(["drive", "revise", lane, "-"], stdin_text=json.dumps(revise_ok))
            calls += 1
            assert r_rev.returncode == 0, r_rev.stderr

            r_dec = run_ccu(["decide", ask_id, json.dumps(valid_decision_doc(dh, "Alpha policy"))])
            calls += 1
            assert r_dec.returncode == 0, r_dec.stderr
            dec_reply = json.loads(r_dec.stdout)
            assert dec_reply["decision"].startswith("dec-")

            r_log = run_ccu(["log", ask_id, "--limit", "10"])
            calls += 1
            assert r_log.returncode == 0, r_log.stderr
            assert r_log.stdout.strip()

            emit_stream(
                cli,
                model,
                f"revised and decided {dec_reply['decision']}",
                tool_calls=calls,
                report_usage=report_usage,
            )
            return

        ask_id = proj["open"][0]["id"]
        assert any(ev["kind"] == "decision.answered" for ev in wake["events"])
        r_rul = run_ccu(
            ["ruling", lane, "Serve static objects directly with versioned URLs.", "--source", "owner-answer"]
        )
        calls += 1
        assert r_rul.returncode == 0, r_rul.stderr
        r_say = run_ccu(
            [
                "say",
                ask_id,
                json.dumps({"title": "Update", "blocks": [{"kind": "text", "text": "Applied ruling cleanly."}]}),
                "--done",
            ]
        )
        calls += 1
        assert r_say.returncode == 0, r_say.stderr
        emit_stream(cli, model, "recorded ruling and replied", tool_calls=calls, report_usage=report_usage)
        return

    if mode == "reject_and_correct":
        if wake_num == 1:
            # 1) Same-wake daemon refusal (empty items) -> inspect stderr -> immediately correct
            r_bad = run_ccu(["drive", "start", lane, "-"], stdin_text=json.dumps({"deliverable": "", "items": []}))
            calls += 1
            assert r_bad.returncode != 0
            assert r_bad.stderr.strip()

            r_ok = run_ccu(["drive", "start", lane, "-"], stdin_text=json.dumps(drive_def))
            calls += 1
            assert r_ok.returncode == 0, r_ok.stderr
            emit_stream(cli, model, "corrected drive.started in same wake", tool_calls=calls)
            return

        if wake_num == 2:
            assert len(history[0]["refusals"]) == 1
            assert history[0]["refusals"][0]["kind"] == "drive.started"
            dh = wake["available_decision_handles"][0]
            ask_id = proj["open"][0]["id"]

            # 2) Same-wake Click CLI rejection (missing options block on decide) -> immediately correct
            bad_doc = {"title": f"Alpha [{dh}]", "blocks": [{"kind": "text", "text": "missing options block"}]}
            r_bad_dec = run_ccu(["decide", ask_id, json.dumps(bad_doc)])
            calls += 1
            assert r_bad_dec.returncode == 2, f"expected Click exit 2, got {r_bad_dec.returncode}: {r_bad_dec.stderr}"
            assert "options block" in r_bad_dec.stderr

            r_ok_dec = run_ccu(["decide", ask_id, json.dumps(valid_decision_doc(dh, "Alpha policy"))])
            calls += 1
            assert r_ok_dec.returncode == 0, r_ok_dec.stderr

            # 3) Cross-wake daemon refusal: invalid revise dep left uncorrected until Wake 3!
            bad_rev = {
                "items": [
                    {
                        "id": "item-gamma",
                        "brief": "Run gamma check",
                        "worker": "job",
                        "command": "pytest -q",
                        "host": "box",
                        "after": ["nonexistent-prereq"],
                    }
                ]
            }
            r_bad_rev = run_ccu(["drive", "revise", lane, "-"], stdin_text=json.dumps(bad_rev))
            calls += 1
            assert r_bad_rev.returncode == 1
            assert r_bad_rev.stderr.strip()

            emit_stream(cli, model, "corrected decide in wake 2; revise failed for wake 3 recovery", tool_calls=calls)
            return

        # Wake 3: inspect Wake 2's refusal in session_history and correct drive.revise across wakes!
        w2_refusals = history[1]["refusals"]
        assert any(r["kind"] == "drive.revised" for r in w2_refusals), f"missing w2 revise refusal: {w2_refusals}"
        w2_calls = history[1].get("tool_calls", ())
        assert any(
            c["tool"] == "drive.revised" and not c["accepted"] and c["source"] == "runtime_validator" for c in w2_calls
        )

        r_fixed_rev = run_ccu(["drive", "revise", lane, "-"], stdin_text=json.dumps(revise_ok))
        calls += 1
        assert r_fixed_rev.returncode == 0, r_fixed_rev.stderr

        # Also prove Click missing-required-option rejection + immediate correction on ccu ruling
        r_bad_rul = run_ccu(["ruling", lane, "Serve static objects directly with versioned URLs."])
        calls += 1
        assert r_bad_rul.returncode == 2
        assert "--source" in r_bad_rul.stderr

        r_ok_rul = run_ccu(
            ["ruling", lane, "Serve static objects directly with versioned URLs.", "--source", "dec-answer"]
        )
        calls += 1
        assert r_ok_rul.returncode == 0, r_ok_rul.stderr
        emit_stream(cli, model, "recovered drive.revised across wakes and corrected ruling", tool_calls=calls)
        return

    raise AssertionError(f"unknown DOUBLE_MODE {mode!r}")


if __name__ == "__main__":
    main()
"""


def _write_synthetic_cli_double(tmp_path: Path) -> Path:
    script = tmp_path / "synthetic_cli_double.py"
    script.write_text(_SYNTHETIC_CLI_DOUBLE_SCRIPT, encoding="utf-8")
    return script


def _four_arm_plugin_configs() -> dict[str, eval_run.ModelConfig]:
    return {
        "astra:medium": eval_run.ModelConfig(
            name="astra-medium", cli="codex", model="gpt-6.3-astra", effort="medium", plugin=True
        ),
        "astra:high": eval_run.ModelConfig(
            name="astra-high", cli="codex", model="gpt-6.3-astra", effort="high", plugin=True
        ),
        "fable:high": eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high", plugin=True),
        "carbon:high": eval_run.ModelConfig(
            name="carbon-xhigh", cli="gemini", model="gemini-4-carbon", effort="high", plugin=False
        ),
    }


def _make_double_client(
    cfg: eval_run.ModelConfig,
    script: Path,
    case: runner.RunnerDriveCase,
    *,
    mode: str,
    enforce_prompt_parity: bool = False,
) -> runner.SyntheticCliProviderClient:
    return runner.make_synthetic_cli_client(
        cfg,
        (sys.executable, str(script)),
        extra_env={
            "DOUBLE_CLI": cfg.cli,
            "DOUBLE_MODEL": cfg.model,
            "DOUBLE_EFFORT": cfg.effort,
            "DOUBLE_MODE": mode,
            "DOUBLE_LANE": case.lane,
            "DOUBLE_DELIVERABLE": case.deliverable,
            "DOUBLE_EXPECT_PLUGIN": "1" if cfg.plugin else "0",
            # Deliberately seed fake secret keys to prove SyntheticCliProviderClient strips them!
            "OPENAI_API_KEY": "must-be-stripped",
            "ANTHROPIC_API_KEY": "must-be-stripped",
            "GEMINI_API_KEY": "must-be-stripped",
            "GOOGLE_API_KEY": "must-be-stripped",
            "CCU_URL": "http://127.0.0.1:9",
        },
        enforce_prompt_parity=enforce_prompt_parity,
    )


def test_assistant_json_never_mistaken_for_executed_ccu_call_all_four_arms(tmp_path: Path) -> None:
    assert not hasattr(runner, "_extract_actions_from_text")
    script = _write_synthetic_cli_double(tmp_path)
    case = _make_three_wake_case()
    configs = _four_arm_plugin_configs()

    for arm, cfg in configs.items():
        client = _make_double_client(cfg, script, case, mode="json_only")
        res = runner.run_multi_wake_drive(case, "order-a", cfg, client, repeat=1, system_prompt="sys")
        assert res.succeeded is True, f"{arm}: {res.error}"
        assert res.replay_state_matches is True
        assert res.executed_tool_calls == ()
        assert res.action_refusals == ()
        assert res.rejected_tool_calls == ()
        assert all(wr.applied_actions == () for wr in res.wake_records)
        assert all(wr.executed_tool_calls == () for wr in res.wake_records)
        assert all('"actions"' in wr.assistant_text for wr in res.wake_records)
        assert not any(ev.actor == "coordinator" for ev in res.trace.events)
        assert res.usage_complete is True
        assert res.attributed_dollars is not None and res.attributed_dollars > 0


def test_synthetic_cli_doubles_exercise_real_ccu_command_result_interaction_all_four_arms(tmp_path: Path) -> None:
    script = _write_synthetic_cli_double(tmp_path)
    case = _make_three_wake_case()
    configs = _four_arm_plugin_configs()
    wake1_digests: dict[str, str] = {}

    for arm, cfg in configs.items():
        is_supported = runner.production_arm_error(cfg) is None
        prompt = runner.compose_production_prompt(cfg) if is_supported else runner.load_owner_system_prompt()
        client = _make_double_client(
            cfg,
            script,
            case,
            mode="happy_four_arms",
            enforce_prompt_parity=is_supported,
        )
        res = runner.run_multi_wake_drive(
            case,
            "order-a",
            cfg,
            client,
            repeat=1,
            system_prompt=prompt,
            require_prompt_parity=is_supported,
        )
        assert res.succeeded is True, f"{arm} failed: {res.error}"
        assert res.error is None
        assert res.replay_state_matches is True
        assert res.action_refusals == ()
        assert res.answer_routing_errors == ()
        assert res.unpublished_decisions == ()
        assert res.usage_complete is True
        assert res.attributed_dollars is not None and res.attributed_dollars > 0
        if is_supported:
            assert res.prompt_parity is not None and res.prompt_parity.verified is True
            if cfg.cli == "claude":
                assert res.prompt_parity.plugin is True
                assert res.prompt_parity.plugin_flag_matches is True

        # Every arm executed real read-only + mutating ccu commands over the isolated socket
        tools_seen = [c.tool for c in res.executed_tool_calls]
        assert "show" in tools_seen
        assert "drive.check" in tools_seen
        assert "drive.started" in tools_seen
        assert "drive.revised" in tools_seen
        assert "decide" in tools_seen
        assert "log" in tools_seen
        assert "ruling" in tools_seen
        assert "say" in tools_seen
        assert all(c.accepted and c.exit_code == 0 for c in res.executed_tool_calls)

        # Bogus JSON in wake 1 assistant text was NOT executed as a ruling!
        ruling_events = [e for e in res.trace.events if e.actor == "coordinator" and e.kind == "ruling.recorded"]
        assert len(ruling_events) == 1
        assert ruling_events[0].data["words"] == "Serve static objects directly with versioned URLs."

        assert ("w2-evidence", "item-alpha", "research") in res.realized_order
        assert ("w3-answer", "item-beta", "implement") in res.realized_order
        assert ("w3-answer", "item-gamma", "job") in res.realized_order
        assert any(e.actor == "environment" and e.kind == "owner.answered" for e in res.trace.events)
        wake1_digests[arm] = res.wake_records[0].wake_input_digest

    # All four arms received byte-for-byte identical wake-1 inputs
    assert len(set(wake1_digests.values())) == 1


def test_synthetic_cli_doubles_rejection_and_correction_same_and_cross_wake_all_four_arms(tmp_path: Path) -> None:
    script = _write_synthetic_cli_double(tmp_path)
    case = _make_three_wake_case()
    configs = _four_arm_plugin_configs()

    for arm, cfg in configs.items():
        client = _make_double_client(cfg, script, case, mode="reject_and_correct")
        res = runner.run_multi_wake_drive(case, "order-a", cfg, client, repeat=1, system_prompt="sys")
        assert res.succeeded is True, f"{arm}: {res.error}"
        assert res.replay_state_matches is True
        assert res.answer_routing_errors == ()
        assert res.unpublished_decisions == ()

        # 4 real rejections across the 3 wakes:
        #   w1: drive.started (runtime_validator, corrected same wake)
        #   w2: decide (cli_validator, corrected same wake) + drive.revised (runtime_validator, corrected in w3)
        #   w3: ruling (cli_validator missing --source, corrected same wake)
        assert len(res.action_refusals) == 4
        assert len(res.rejected_tool_calls) == 4

        by_tool_rej = {(r.wake_index, r.tool): r for r in res.rejected_tool_calls}
        w1_start = by_tool_rej[(1, "drive.started")]
        assert w1_start.source == "runtime_validator"
        assert w1_start.attempt == 1
        assert w1_start.attempts_for_target == 2
        assert w1_start.eventually_succeeded is True

        w2_dec = by_tool_rej[(2, "decide")]
        assert w2_dec.source == "cli_validator"
        assert w2_dec.attempt == 1
        assert w2_dec.attempts_for_target == 2
        assert w2_dec.eventually_succeeded is True

        w2_rev = by_tool_rej[(2, "drive.revised")]
        assert w2_rev.source == "runtime_validator"
        assert w2_rev.attempt == 1
        assert w2_rev.attempts_for_target == 1
        assert w2_rev.eventually_succeeded is False

        w3_rul = by_tool_rej[(3, "ruling")]
        assert w3_rul.source == "cli_validator"
        assert w3_rul.attempt == 1
        assert w3_rul.attempts_for_target == 2
        assert w3_rul.eventually_succeeded is True

        # Cross-wake correction succeeded on wake 3!
        assert any(a["kind"] == "drive.revised" for a in res.wake_records[2].applied_actions)
        assert any(a["kind"] == "ruling" for a in res.wake_records[2].applied_actions)

        rej_report = runner.build_tool_rejection_report([res])
        assert rej_report.rejected_calls == 4
        assert rej_report.accepted_calls == 4
        assert rej_report.attempted_calls == 8
        assert rej_report.rejection_rate == pytest.approx(0.5)
        assert rej_report.by_tool["drive.started"] == {"attempted": 2, "accepted": 1, "rejected": 1}
        assert rej_report.by_tool["decide"] == {"attempted": 2, "accepted": 1, "rejected": 1}
        assert rej_report.by_tool["drive.revised"] == {"attempted": 2, "accepted": 1, "rejected": 1}
        assert rej_report.by_tool["ruling"] == {"attempted": 2, "accepted": 1, "rejected": 1}

    # fail_on_refusal=True stops the wake immediately when real ccu refusal occurs
    strict_cfg = configs["fable:high"]
    strict_client = _make_double_client(strict_cfg, script, case, mode="reject_and_correct")
    strict_res = runner.run_multi_wake_drive(
        case, "order-a", strict_cfg, strict_client, repeat=1, system_prompt="sys", fail_on_refusal=True
    )
    assert strict_res.succeeded is False
    assert strict_res.error is not None and "drive.started" in strict_res.error


def test_synthetic_cli_doubles_with_opening_dedup_budget_guard_unreported_usage_and_isolation(
    tmp_path: Path,
) -> None:
    script = _write_synthetic_cli_double(tmp_path)
    case = _make_three_wake_case()
    configs = _four_arm_plugin_configs()
    arms = tuple(configs)

    # 1) Paired-order pilot with synthetic CLI doubles: shared openings run once, order-b replays cleanly
    providers = {arm: _make_double_client(cfg, script, case, mode="reject_and_correct") for arm, cfg in configs.items()}
    guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0)
    dedup = runner.OpeningDeduplicator()
    est = {arm: runner.GroupArmEstimate(run_usd=5.0, retry_usd=5.0, judge_usd=1.0) for arm in arms}
    groups = (
        runner.MatchedGroupSpec("g-a", case.id, "order-a", repeat=1, arm_estimates=est),
        runner.MatchedGroupSpec("g-b", case.id, "order-b", repeat=1, arm_estimates=est),
    )
    pilot = runner.run_matched_pilot(
        {case.id: case},
        configs,
        providers,
        groups,
        budget_guard=guard,
        deduplicator=dedup,
        system_prompt="sys",
    )
    assert pilot.stopped_reason is None
    assert pilot.settled_groups == ("g-a", "g-b")
    assert len(pilot.runs) == 8
    order_a_runs = [r for r in pilot.runs if r.trace.order_id == "order-a"]
    order_b_runs = [r for r in pilot.runs if r.trace.order_id == "order-b"]
    assert all(r.succeeded and r.replay_state_matches for r in pilot.runs)
    assert all(not r.wake_records[0].reused for r in order_a_runs)
    assert all(r.wake_records[0].reused for r in order_b_runs)
    assert all(r.wake_records[0].incremental_dollars == 0.0 for r in order_b_runs)
    # Reused order-b wake 1 preserved the wake-1 drive.started refusal and replay state
    assert all(len(r.wake_records[0].refusals) == 1 for r in order_b_runs)
    assert all(r.wake_records[0].refusals[0].kind == "drive.started" for r in order_b_runs)
    assert pilot.budget_report["shared_opening_savings_usd"] > 0.0

    # 2) Unreported stream usage from a synthetic CLI double blocks further budget-guard launches
    unrep_provs = {arm: _make_double_client(cfg, script, case, mode="unreported_usage") for arm, cfg in configs.items()}
    unrep_guard = runner.MatchedGroupBudgetGuard(arms, ceiling_usd=500.0)
    unrep_pilot = runner.run_matched_pilot(
        {case.id: case},
        configs,
        unrep_provs,
        (runner.MatchedGroupSpec("g-unrep", case.id, "order-a", repeat=1, arm_estimates=est),),
        budget_guard=unrep_guard,
        system_prompt="sys",
    )
    assert len(unrep_pilot.runs) == 1
    assert unrep_pilot.runs[0].usage_complete is False
    assert unrep_pilot.runs[0].attributed_dollars is None
    assert unrep_pilot.stopped_reason is not None and "unreported" in unrep_pilot.stopped_reason

    # 3) Forbidden offline ccu commands (daemon, sim, box, steer, search) + boolean flag before subject on Click error
    forb_cfg = configs["astra:medium"]
    forb_client = _make_double_client(forb_cfg, script, case, mode="forbidden_commands")
    forb_res = runner.run_multi_wake_drive(case, "order-a", forb_cfg, forb_client, repeat=1, system_prompt="sys")
    assert forb_res.succeeded is True
    assert len(forb_res.wake_records[0].rejected_tool_calls) == 6
    assert all(r["source"] == "cli_validator" for r in forb_res.wake_records[0].rejected_tool_calls)
    say_rej = next(r for r in forb_res.wake_records[0].rejected_tool_calls if r["tool"] == "say")
    assert say_rej["subject"].startswith("ask-")

    # 3b) Timeout preserves partial ccu calls executed before timeout AND marks usage unreported (never $0)
    to_client = _make_double_client(forb_cfg, script, case, mode="timeout_after_call")
    to_res = runner.run_multi_wake_drive(
        case, "order-a", forb_cfg, to_client, repeat=1, system_prompt="sys", wake_timeout_seconds=1.5
    )
    assert to_res.succeeded is False
    assert to_res.error is not None and "timed out" in to_res.error
    assert to_res.usage_complete is False
    assert to_res.attributed_dollars is None
    assert any(c.tool == "show" and c.accepted for c in to_res.executed_tool_calls)

    # 3c) Separate five-section ArmEvaluationReport works cleanly on synthetic CLI double runs
    arm_rep = runner.build_arm_evaluation_report("fable:high", {case.id: case}, order_a_runs)
    assert arm_rep.tool_rejections.rejected_calls == 4
    assert arm_rep.tool_rejections.accepted_calls == 4
    assert arm_rep.cost_per_wake.has_unreported_usage is False
    assert arm_rep.cost_per_wake.actual_total_dollars is not None and arm_rep.cost_per_wake.actual_total_dollars > 0
    assert arm_rep.time.total_attributed_wall_seconds > 0

    # 4) Live SubprocessProviderClient still fails closed without auth, on prompt drift, and without WakeCcuBridge
    with pytest.raises(ValueError, match="absolute path"):
        runner.make_synthetic_cli_client(configs["astra:medium"], ("codex",))

    valid_auth = runner.LiveAuthorization(
        authorized=True,
        allow_paid_calls=True,
        owner_ruling_id="ruling-108086",
        runtime_installed_sha="043b9318",
        operator_allowance_confirmed=True,
        budget_ceiling_usd=1250.0,
    )
    astra_cfg = configs["astra:medium"]
    exact_prompt = runner.compose_production_prompt(astra_cfg)
    live_client = runner.make_provider_client(astra_cfg)
    live_client._resolve_live_binary = lambda: [sys.executable, str(script)]  # type: ignore[method-assign]
    live_client._live_env_overrides = lambda: {}  # type: ignore[method-assign]
    req_no_bridge = runner.ProviderWakeRequest(
        case_id=case.id,
        order_id="order-a",
        repeat=1,
        wake_id="w1-start",
        wake_index=1,
        config=astra_cfg,
        arm="astra:medium",
        system_prompt=exact_prompt,
        wake_input={"now": "t1"},
        session_history=(),
        prompt_text="{}",
        timeout_seconds=30.0,
        ccu_bridge=None,
    )
    with pytest.raises(RuntimeError, match="WakeCcuBridge"):
        live_client.invoke_wake(req_no_bridge, authorization=valid_auth)
