"""Offline unit tests for evals/drives/runner.py (Step 1: providers, authorization, metering, history)."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from evals import run as eval_run
from evals.drives import runner


def _four_arm_configs() -> dict[str, eval_run.ModelConfig]:
    return {
        "astra:medium": eval_run.ModelConfig(
            name="astra-medium", cli="codex", model="gpt-6.3-astra", effort="medium"
        ),
        "astra:high": eval_run.ModelConfig(name="astra-high", cli="codex", model="gpt-6.3-astra", effort="high"),
        "fable:high": eval_run.ModelConfig(name="fable-high", cli="claude", model="fable", effort="high"),
        "carbon:high": eval_run.ModelConfig(
            name="carbon-xhigh", cli="gemini", model="gemini-4-carbon", effort="high"
        ),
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

