from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

from cc_unichat import codex, run
from cc_unichat.hosts import PROFILES
from cc_unichat.model import OWNER, Run

ROOT = Path(__file__).resolve().parent.parent
CODEX = Path(__file__).parent / "fixtures" / "codex-0.160.1.jsonl"


def load_eval_runner() -> ModuleType:
    name = "ccu_eval_run_models_test"
    if (existing := sys.modules.get(name)) is not None:
        return existing
    spec = importlib.util.spec_from_file_location(name, ROOT / "evals" / "run.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_runtime_profiles_and_codex_billing_support_astra_63_and_retain_62_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    r63 = PROFILES["prices"]["gpt-6.3-astra"]
    r62 = PROFILES["prices"]["gpt-6.2-astra"]

    want_usd = (
        300 * r63["input_tokens"]
        + 64572 * r63["cache_read_input_tokens"]
        + 23304 * r63["cache_write_input_tokens"]
        + 1564 * r63["output_tokens"]
    ) / 1_000_000
    want_usd_62 = (
        300 * r62["input_tokens"]
        + 64572 * r62["cache_read_input_tokens"]
        + 23304 * r62["cache_write_input_tokens"]
        + 1564 * r62["output_tokens"]
    ) / 1_000_000
    assert codex.dollars("gpt-6.3-astra", 300, 64572, 23304, 1564) == pytest.approx(want_usd)
    assert codex.dollars("gpt-6.2-astra", 300, 64572, 23304, 1564) == pytest.approx(want_usd_62)

    stream = tmp_path / "astra63.jsonl"
    head = json.dumps({"type": "ccu.start", "host": "local", "model": "gpt-6.3-astra"}).encode() + b"\n"
    stream.write_bytes(head + CODEX.read_bytes() + run.EXIT.encode() + b"0}\n")
    outcome = run.ended_from(Run(id="run-63", wait=OWNER, role="owner", about="lane-a"), run.inspect_stream(stream))
    assert outcome is not None
    kind, subject, data = outcome
    assert (kind, subject) == ("run.ended", "run-63")
    assert data["outcome"] == "ok" and data["model"] == "gpt-6.3-astra"
    assert data["tokens"] == {
        "gpt-6.3-astra/input": 300,
        "gpt-6.3-astra/output": 1564,
        "gpt-6.3-astra/cache_read": 64572,
        "gpt-6.3-astra/cache_write": 23304,
    }
    assert data["dollars"] == pytest.approx(want_usd)

    base = {
        "input_tokens": 352796,
        "cached_input_tokens": 340000,
        "cache_write_input_tokens": 10000,
        "output_tokens": 2000,
    }
    totals = {
        "input_tokens": 436466,
        "cached_input_tokens": 422000,
        "cache_write_input_tokens": 10000,
        "output_tokens": 2500,
    }
    tr = codex.Translator()
    tr.translate({"type": "ccu.start", "host": "local", "model": "gpt-6.3-astra", "base": base})
    tr.translate({"type": "thread.started", "thread_id": "t-fork-63"})
    res = tr.translate({"type": "turn.completed", "usage": totals})
    assert res["modelUsage"]["gpt-6.3-astra"] == {
        "inputTokens": 1670,
        "outputTokens": 500,
        "cacheReadInputTokens": 82000,
        "cacheCreationInputTokens": 0,
        "costUSD": pytest.approx(codex.dollars("gpt-6.3-astra", 1670, 82000, 0, 500)),
    }

    msg_cost, msg_tokens = run.cost(
        {
            "model": "gpt-6.3-astra",
            "usage": {
                "input_tokens": 1000,
                "cache_read_input_tokens": 5000,
                "output_tokens": 250,
            },
        }
    )
    want_msg = (1000 * r63["input_tokens"] + 5000 * r63["cache_read_input_tokens"] + 250 * r63["output_tokens"]) / 1e6
    assert msg_cost == pytest.approx(want_msg)
    assert msg_tokens == {
        "gpt-6.3-astra/input": 1000,
        "gpt-6.3-astra/cache_read": 5000,
        "gpt-6.3-astra/output": 250,
    }


def test_eval_run_refuses_to_start_without_the_pinned_cc_ui(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ev = load_eval_runner()
    monkeypatch.setattr(ev.pages, "MODULES", tmp_path)

    def started(*_: object) -> None:
        raise AssertionError("a run started")

    monkeypatch.setattr(ev, "load_role_prompt", started)
    argv = ["run", "--cases", "status-at-a-glance", "--no-judge"]
    with pytest.raises(SystemExit, match="No run started"):
        ev.main(argv)

    (tmp_path / "cc-ui").mkdir()
    pin = json.loads((ev.pages.SITE / "package.json").read_text())["dependencies"]["cc-ui"].rpartition("#v")[2]
    (tmp_path / "cc-ui" / "package.json").write_text(json.dumps({"version": pin}))
    with pytest.raises(AssertionError, match="a run started"):
        ev.main(argv)


def test_eval_models_and_pricing_cover_astra_63_both_tiers_and_retain_62() -> None:
    ev = load_eval_runner()
    configs, _, _ = ev.load_models()

    owner_prompt = ev.RolePrompt("", "", {"model": "gpt-6.3-astra", "effort": "medium"}, {}, {})
    shipped = ev.effective_config(configs["shipped"], owner_prompt)
    assert (shipped.cli, shipped.model, shipped.effort) == ("codex", "gpt-6.3-astra", "medium")

    want_price = ev.Price(
        input=8.0,
        cached_input=0.4,
        output=40.0,
        cache_write=10.0,
        long_context_threshold=272000,
        long_input=16.0,
        long_cached_input=0.8,
        long_cache_write=20.0,
        long_output=60.0,
    )
    prices = {"gpt-6.3-astra": want_price, "gpt-6.2-astra": want_price}

    std_want = round((10_000 * 8.0 + 200_000 * 0.4 + 62_000 * 10.0 + 5_000 * 40.0) / 1_000_000.0, 6)
    for model in ("gpt-6.3-astra", "gpt-6.2-astra"):
        assert ev.compute_dollars(model, prices, 272_000, 200_000, 62_000, 5_000, None) == pytest.approx(std_want)
        assert ev.compute_dollars(model, prices, 272_000, 200_000, 62_000, 5_000, 272_000) == pytest.approx(std_want)

    long_want = round((10_001 * 16.0 + 200_000 * 0.8 + 62_000 * 20.0 + 5_000 * 60.0) / 1_000_000.0, 6)
    for model in ("gpt-6.3-astra", "gpt-6.2-astra"):
        assert ev.compute_dollars(model, prices, 272_001, 200_000, 62_000, 5_000, 272_001) == pytest.approx(long_want)

    for model in ("gpt-6.3-astra", "gpt-6.2-astra"):
        std_metrics = ev.parse_codex_stream(CODEX.read_bytes(), model, prices)
        want_fixture = round((300 * 8.0 + 64572 * 0.4 + 23304 * 10.0 + 1564 * 40.0) / 1_000_000.0, 6)
        assert std_metrics.dollars == pytest.approx(want_fixture)

        long_stream = (
            "\n".join(
                [
                    json.dumps({"type": "thread.started", "thread_id": "t-long"}),
                    json.dumps({"type": "item.completed", "item": {"id": "m1", "type": "agent_message", "text": "ok"}}),
                    json.dumps(
                        {
                            "type": "turn.completed",
                            "usage": {
                                "input_tokens": 272_001,
                                "cached_input_tokens": 200_000,
                                "cache_write_input_tokens": 62_000,
                                "output_tokens": 5_000,
                            },
                        }
                    ),
                ]
            ).encode()
            + b"\n"
        )
        long_metrics = ev.parse_codex_stream(long_stream, model, prices)
        assert long_metrics.first_call_input_tokens == 272_001
        assert long_metrics.dollars == pytest.approx(long_want)


def test_eval_judge_input_preserves_card_and_contestant_blindness() -> None:
    ev = load_eval_runner()
    card_doc = {
        "title": "Run the coordinator pilot?",
        "blocks": [
            {"kind": "story", "happened": "Evaluation plan is ready.", "matters": "Needs go-ahead before spending."},
            {
                "kind": "options",
                "options": [
                    {"label": "Pilot, cap $1,250", "detail": "Run matched comparison.", "cost": "up to $1,250"},
                    {"label": "Wait", "detail": "Hold until next milestone."},
                ],
                "recommended": "Pilot, cap $1,250",
            },
        ],
    }
    rendered = ev.render_stub_log(
        [ev.StubCall(wall=101.5, verb="ccu", argv=("ccu", "decide", "ask-1", json.dumps(card_doc)))],
        start_wall=100.0,
    )
    case_snapshot = {
        "id": "blind-check",
        "pattern": "decision-card",
        "role": "owner",
        "project": "Test project.",
        "wake": {"now": "Fri 4:19 PM", "events": [], "projection": {}},
        "good": ["Presents options cleanly."],
        "bad": ["Leaks contestant identity."],
    }
    run_record = {
        "config": "astra-medium",
        "cli": "codex",
        "model": "gpt-6.3-astra",
        "effort": "medium",
        "dollars": 0.42,
        "exit_code": 0,
        "timed_out": False,
        "wall_seconds": 1.5,
        "seconds_to_first_post": 1.5,
        "seconds_to_first_reply": 1.5,
        "tool_calls": 1,
        "ccu_calls": 1,
        "reads": 0,
        "stub_reads": 0,
        "builtin_reads": 0,
        "checks": {},
        "rendered_actions": rendered,
        "final_text": "Card posted.",
    }
    prompt = ev.build_judge_input(case_snapshot, run_record)
    assert "Title: Run the coordinator pilot?" in prompt
    assert "Recommended: Pilot, cap $1,250" in prompt
    for leak in ("gpt-6.3-astra", "gpt-6.2-astra", "astra-medium", "codex", "0.42"):
        assert leak not in prompt.lower()


def test_living_page_eval_checks_catch_missing_redraw_link_and_schedule() -> None:
    ev = load_eval_runner()
    case = ev.Case(
        id="hourly-check",
        pattern="living page",
        source="unit",
        role="owner",
        wake={},
        padding=0,
        stub_show={},
        stub_files={},
        checks={"page": "page-lane-sync", "linked": "page-lane-sync", "scheduled": "some"},
        good=(),
        bad=(),
    )

    def parse(*argvs: tuple[str, ...]) -> list[object]:
        return [p for a in argvs if (p := ev.parse_ccu_call(ev.StubCall(wall=1.0, verb="ccu", argv=a))) is not None]

    bad_calls = parse(
        ("ccu", "page", "lane-sync", '{"title":"x","blocks":[{"kind":"text","text":"a"}]}'),
        ("ccu", "say", "ask-1", '{"title":"Update","blocks":[{"kind":"text","text":"Same link as before."}]}'),
        ("ccu", "task", "ask-1", "follow up", "--role", "research"),
    )
    _, failed = ev.evaluate_checks(case, bad_calls, total_reads=0)
    assert set(failed) == {"page", "linked", "scheduled"}

    good_say = '{"title":"Update","blocks":[{"kind":"text","text":"New result. {page-lane-sync|Status}"}]}'
    good_calls = parse(
        ("ccu", "page", "lane-sync", '{"title":"x","blocks":[{"kind":"text","text":"a"}]}', "--page", "page-lane-sync"),
        ("ccu", "say", "ask-1", good_say),
        ("ccu", "task", "ask-1", "next hour", "--at", "1h"),
    )
    _, failed = ev.evaluate_checks(case, good_calls, total_reads=0)
    assert failed == []
