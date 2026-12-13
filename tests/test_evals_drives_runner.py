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
