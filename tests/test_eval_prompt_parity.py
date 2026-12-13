from __future__ import annotations

import importlib.util
import json
import os
import stat
import sys
from pathlib import Path
from types import ModuleType

import pytest

from cc_unichat import changes, run

ROOT = Path(__file__).resolve().parent.parent


def load_eval_runner() -> ModuleType:
    name = "ccu_eval_run_parity_test"
    if (existing := sys.modules.get(name)) is not None:
        return existing
    spec = importlib.util.spec_from_file_location(name, ROOT / "evals" / "run.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def make_case(ev: ModuleType, role: str) -> object:
    return ev.Case(
        id=f"synthetic-{role}",
        pattern="parity",
        source="synthetic",
        role=role,
        wake={"now": "Sun 6:00 AM", "events": [], "projection": {}},
        padding=0,
        stub_show={},
        stub_files={},
        checks={},
        good=("Synthetic good criterion.",),
        bad=("Synthetic bad criterion.",),
    )


def make_fake_bin(bin_dir: Path, name: str) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    target = bin_dir / name
    target.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return target


def write_synthetic_package(
    root: Path,
    *,
    interface: str,
    owner_model: str,
    owner_plugin: bool,
    skills: dict[str, str],
) -> Path:
    """Create a minimal synthetic cc_unichat package for offline loader and parity tests."""
    pkg = root / "cc_unichat"
    (pkg / "plugin" / "skills").mkdir(parents=True, exist_ok=True)
    for skill_name, body in skills.items():
        skill_dir = pkg / "plugin" / "skills" / skill_name
        skill_dir.mkdir(parents=True, exist_ok=True)
        (skill_dir / "SKILL.md").write_text(body, encoding="utf-8")

    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "changes.py").write_text("REPOS = {'synthetic/repo': object()}\n", encoding="utf-8")
    run_src = f"""from __future__ import annotations

import json
from pathlib import Path

PLUGIN = Path(__file__).with_name("plugin")
PROFILES = {{
    "session": {{
        "env": {{"SYNTH_ENV": "1"}},
        "settings": {{"autoMemoryEnabled": False}},
    }},
    "role": {{
        "owner": {{
            "model": {owner_model!r},
            "effort": "medium",
            "host": "local",
            "plugin": {owner_plugin!r},
        }},
        "side": {{
            "model": {owner_model!r},
            "effort": "medium",
            "host": "local",
            "verbs": ["say", "show"],
        }},
    }},
}}


def command(role, resume, local, model=None, project_rules="", root=True, fork=None):
    profile = PROFILES["role"][role]
    base = f"SYNTH-BASE role={{role}} rules={{project_rules}}"
    picked = profile["model"]
    if picked.startswith("gpt-"):
        rules = base
        if profile.get("plugin"):
            found = sorted((PLUGIN / "skills").glob("*/SKILL.md"))
            joined = "\\n\\n".join(p.read_text(encoding="utf-8").strip() for p in found)
            if joined:
                rules = f"{{rules}}\\n\\n{{joined}}"
        argv = [
            "codex",
            "exec",
            "--json",
            "-m",
            picked,
            "-c",
            f"developer_instructions={{json.dumps(rules, ensure_ascii=False)}}",
            "-",
        ]
        return (argv, b"") if {interface!r} == "shipped" else argv
    if {interface!r} == "shipped":
        lead = base.encode("utf-8")
        argv = ["sh", "-c", 'f=$(mktemp) && "$@" --append-system-prompt-file "$f"', str(len(lead)), "claude", "-p"]
        if profile.get("plugin"):
            argv += ["--plugin-dir", str(PLUGIN)]
        return argv, lead
    argv = ["claude", "-p", "--model", picked]
    if profile.get("plugin"):
        argv += ["--plugin-dir", str(PLUGIN)]
    argv += ["--append-system-prompt", base]
    return argv
"""
    (pkg / "run.py").write_text(run_src, encoding="utf-8")
    return root


def test_extract_command_prompt_supports_shipped_and_prior_interfaces() -> None:
    ev = load_eval_runner()

    codex_prompt = "Role prompt.\n\nSkill body."
    codex_argv = ["codex", "exec", "-c", f"developer_instructions={json.dumps(codex_prompt)}", "-"]
    assert ev.extract_command_prompt((codex_argv, b"")) == (codex_prompt, True)
    assert ev.extract_command_prompt(codex_argv) == (codex_prompt, True)

    claude_prompt = "Claude system prompt with unicode — ✓"
    claude_lead = claude_prompt.encode("utf-8")
    shipped_claude_argv = [
        "sh",
        "-c",
        'dd bs=$0 && "$@" --append-system-prompt-file "$f"',
        str(len(claude_lead)),
        "claude",
    ]
    assert ev.extract_command_prompt((shipped_claude_argv, claude_lead)) == (claude_prompt, False)

    prior_claude_argv = ["claude", "-p", "--append-system-prompt", claude_prompt, "--model", "fable"]
    assert ev.extract_command_prompt(prior_claude_argv) == (claude_prompt, False)

    with pytest.raises(TypeError, match="return type"):
        ev.extract_command_prompt("not-a-launch")
    with pytest.raises(TypeError, match="tuple shape"):
        ev.extract_command_prompt(("bad-argv", b"lead"))
    with pytest.raises(ValueError, match="without a value"):
        ev.extract_command_prompt(["claude", "--append-system-prompt"])
    with pytest.raises(ValueError, match="neither"):
        ev.extract_command_prompt((["claude", "-p"], b""))


@pytest.mark.parametrize("interface", ["shipped", "prior"])
@pytest.mark.parametrize(
    ("owner_model", "owner_plugin"),
    [
        ("gpt-6.3-astra", True),
        ("gpt-6.3-astra", False),
        ("fable", True),
        ("fable", False),
    ],
)
def test_load_role_prompt_handles_shipped_and_prior_synthetic_packages(
    tmp_path: Path,
    interface: str,
    owner_model: str,
    owner_plugin: bool,
) -> None:
    ev = load_eval_runner()
    skills = {
        "alpha": "Alpha skill instructions.\n",
        "beta": "Beta skill instructions.\n",
    }
    pkg_root = write_synthetic_package(
        tmp_path / f"{interface}-{owner_model}-{owner_plugin}",
        interface=interface,
        owner_model=owner_model,
        owner_plugin=owner_plugin,
        skills=skills,
    )
    project_file = tmp_path / "project.md"
    project_file.write_text("Synthetic project rules.", encoding="utf-8")

    rp = ev.load_role_prompt(pkg_root, "owner", project_file)
    want_base = "SYNTH-BASE role=owner rules=Synthetic project rules."
    want_skills = "Alpha skill instructions.\n\nBeta skill instructions."

    assert rp.system_prompt == want_base
    assert rp.skills_text == want_skills
    assert Path(rp.plugin_dir) == (pkg_root / "cc_unichat" / "plugin").resolve()
    assert rp.profile["model"] == owner_model
    assert rp.profile["plugin"] is owner_plugin
    assert rp.session_env == {"SYNTH_ENV": "1"}
    assert rp.session_settings == {"autoMemoryEnabled": False}
    assert rp.arm_prompts == {
        "claude:0": want_base,
        "claude:1": want_base,
        "codex:0": want_base,
        "codex:1": f"{want_base}\n\n{want_skills}",
    }

    owner_case = make_case(ev, "owner")
    for cli, model, plugin, want_prompt in (
        ("codex", "gpt-6.3-astra", True, f"{want_base}\n\n{want_skills}"),
        ("codex", "gpt-6.3-astra", False, want_base),
        ("claude", "fable", True, want_base),
        ("claude", "fable", False, want_base),
    ):
        cfg = ev.ModelConfig(name=f"{cli}-{plugin}", cli=cli, model=model, effort="medium", plugin=plugin)
        assert ev.production_system_prompt(cfg, rp).encode("utf-8") == want_prompt.encode("utf-8")
        assert ev.build_system_prompt(owner_case, cfg, rp).encode("utf-8") == want_prompt.encode("utf-8")


def test_load_role_prompt_restores_shipped_repo_loading_for_owner_and_side(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ev = load_eval_runner()
    project_file = tmp_path / "project.md"
    project_text = "Synthetic offline project rules for loader verification."
    project_file.write_text(project_text, encoding="utf-8")

    monkeypatch.setattr(changes, "REPOS", {})
    want_skills = "\n\n".join(
        p.read_text(encoding="utf-8").strip() for p in sorted((run.PLUGIN / "skills").glob("*/SKILL.md"))
    )
    assert len(want_skills) == 3878

    for role in ("owner", "side"):
        rp = ev.load_role_prompt(ROOT, role, project_file)
        prod_prompt, prod_is_codex = ev.extract_command_prompt(
            run.command(role, None, True, project_rules=project_text)
        )
        assert prod_is_codex is True
        assert rp.skills_text == want_skills
        assert Path(rp.plugin_dir) == run.PLUGIN.resolve()
        if role == "owner":
            assert rp.profile.get("plugin") is True
            assert prod_prompt == f"{rp.system_prompt}\n\n{want_skills}"
            assert rp.arm_prompts["codex:1"] == prod_prompt
            assert rp.arm_prompts["codex:0"] == rp.system_prompt
        else:
            assert not rp.profile.get("plugin")
            assert prod_prompt == rp.system_prompt
            assert rp.arm_prompts["codex:0"] == prod_prompt
            assert rp.arm_prompts["codex:1"] == f"{rp.system_prompt}\n\n{want_skills}"
        assert rp.arm_prompts["claude:0"] == rp.system_prompt
        assert rp.arm_prompts["claude:1"] == rp.system_prompt


@pytest.mark.parametrize("role", ["owner", "side"])
@pytest.mark.parametrize(
    ("cli", "model", "effort", "plugin"),
    [
        ("codex", "gpt-6.3-astra", "medium", True),
        ("codex", "gpt-6.3-astra", "high", False),
        ("codex", "gpt-6.2-sol", "high", True),
        ("codex", "gpt-6.2-sol", "medium", False),
        ("claude", "fable", "xhigh", True),
        ("claude", "fable", "xhigh", False),
        ("claude", "claude-opus-5-5", "high", True),
        ("claude", "claude-opus-5-5", "xhigh", False),
    ],
)
def test_exact_byte_for_byte_production_prompt_parity_for_supported_arms(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    role: str,
    cli: str,
    model: str,
    effort: str,
    plugin: bool,
) -> None:
    ev = load_eval_runner()
    project_file = tmp_path / "project.md"
    project_text = "Synthetic project rules for byte-for-byte parity."
    project_file.write_text(project_text, encoding="utf-8")

    rp = ev.load_role_prompt(ROOT, role, project_file)
    case = make_case(ev, role)
    cfg = ev.ModelConfig(name=f"{cli}-{model}-{plugin}", cli=cli, model=model, effort=effort, plugin=plugin)

    monkeypatch.setattr(changes, "REPOS", {})
    prod_profile = dict(run.PROFILES["role"][role]) | {"model": model, "effort": effort, "plugin": plugin}
    monkeypatch.setitem(run.PROFILES["role"], role, prod_profile)
    prod_argv, prod_lead = run.command(role, None, True, project_rules=project_text)
    prod_prompt, prod_is_codex = ev.extract_command_prompt((prod_argv, prod_lead))
    assert prod_is_codex is (cli == "codex")

    eval_prod_prompt = ev.production_system_prompt(cfg, rp)
    eval_build_prompt = ev.build_system_prompt(case, cfg, rp)

    assert eval_prod_prompt.encode("utf-8") == prod_prompt.encode("utf-8")
    assert eval_build_prompt.encode("utf-8") == prod_prompt.encode("utf-8")

    if cli == "codex" and plugin:
        assert eval_build_prompt.count(rp.skills_text) == 1
        assert len(eval_build_prompt) == len(rp.system_prompt) + len("\n\n") + 3878
    else:
        assert rp.skills_text not in eval_build_prompt


def test_shipped_astra_and_fable_invocations_match_production_prompts_and_plugin_flags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ev = load_eval_runner()
    configs, _, _ = ev.load_models()
    project_file = tmp_path / "project.md"
    project_text = "Synthetic project rules for invocation parity."
    project_file.write_text(project_text, encoding="utf-8")

    fake_bin = tmp_path / "bin"
    for tool in ("codex", "claude", "gemini"):
        make_fake_bin(fake_bin, tool)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin")
    monkeypatch.setenv("OPENAI_API_KEY", "synthetic-offline-key")
    monkeypatch.setattr(changes, "REPOS", {})

    owner_rp = ev.load_role_prompt(ROOT, "owner", project_file)
    owner_case = make_case(ev, "owner")

    # Observed shipped Astra config (from_profile=true -> cli='codex', model='gpt-6.3-astra', plugin=True)
    shipped_owner = ev.effective_config(configs["shipped"], owner_rp)
    assert (shipped_owner.cli, shipped_owner.model, shipped_owner.plugin) == ("codex", "gpt-6.3-astra", True)
    prod_owner_prompt, _ = ev.extract_command_prompt(run.command("owner", None, True, project_rules=project_text))

    codex_argv, _, codex_notes = ev.prepare_invocation(
        owner_case, shipped_owner, owner_rp, tmp_path / "work-codex", tmp_path / "meta-codex", ""
    )
    codex_prompt, codex_is_codex = ev.extract_command_prompt(codex_argv)
    assert codex_is_codex is True
    assert codex_prompt.encode("utf-8") == prod_owner_prompt.encode("utf-8")
    assert codex_prompt.count(owner_rp.skills_text) == 1
    assert "--plugin-dir" not in codex_argv
    assert any("developer_instructions" in n for n in codex_notes)

    # Claude Fable with plugin=True vs plugin=False
    for plugin in (True, False):
        fable_cfg = ev.ModelConfig(
            name=f"fable-plugin-{plugin}", cli="claude", model="fable", effort="xhigh", plugin=plugin
        )
        monkeypatch.setitem(
            run.PROFILES["role"],
            "owner",
            dict(owner_rp.profile) | {"model": "fable", "effort": "xhigh", "plugin": plugin},
        )
        prod_claude_argv, prod_claude_lead = run.command("owner", None, True, project_rules=project_text)
        prod_claude_prompt, prod_claude_is_codex = ev.extract_command_prompt((prod_claude_argv, prod_claude_lead))
        assert prod_claude_is_codex is False

        claude_argv, _, _ = ev.prepare_invocation(
            owner_case, fable_cfg, owner_rp, tmp_path / f"work-fable-{plugin}", tmp_path / f"meta-fable-{plugin}", ""
        )
        claude_prompt, claude_is_codex = ev.extract_command_prompt(claude_argv)
        assert claude_is_codex is False
        assert claude_prompt.encode("utf-8") == prod_claude_prompt.encode("utf-8")
        assert owner_rp.skills_text not in claude_prompt
        if plugin:
            assert claude_argv[claude_argv.index("--plugin-dir") + 1] == owner_rp.plugin_dir
            assert "--plugin-dir" in prod_claude_argv
        else:
            assert "--plugin-dir" not in claude_argv
            assert "--plugin-dir" not in prod_claude_argv


def test_manual_role_prompt_never_duplicates_skills_and_handles_empty_skills() -> None:
    ev = load_eval_runner()
    owner_case = make_case(ev, "owner")
    base = "Synthetic base prompt."
    skills = "Synthetic SKILL.md content."

    clean_rp = ev.RolePrompt(base, skills, "/tmp/pkg/cc_unichat/plugin", {"model": "gpt-6.3-astra"}, {}, {})
    preappended_rp = ev.RolePrompt(
        f"{base}\n\n{skills}", skills, "/tmp/pkg/cc_unichat/plugin", {"model": "gpt-6.3-astra"}, {}, {}
    )
    empty_skills_rp = ev.RolePrompt(base, "", "/tmp/pkg/cc_unichat/plugin", {"model": "gpt-6.3-astra"}, {}, {})

    codex_plugin = ev.ModelConfig(name="a-p", cli="codex", model="gpt-6.3-astra", effort="medium", plugin=True)
    codex_plain = ev.ModelConfig(name="a-np", cli="codex", model="gpt-6.3-astra", effort="medium", plugin=False)
    claude_plugin = ev.ModelConfig(name="f-p", cli="claude", model="fable", effort="xhigh", plugin=True)
    claude_plain = ev.ModelConfig(name="f-np", cli="claude", model="fable", effort="xhigh", plugin=False)

    assert ev.build_system_prompt(owner_case, codex_plugin, clean_rp) == f"{base}\n\n{skills}"
    assert ev.build_system_prompt(owner_case, codex_plugin, preappended_rp) == f"{base}\n\n{skills}"
    assert ev.build_system_prompt(owner_case, codex_plugin, preappended_rp).count(skills) == 1
    assert ev.build_system_prompt(owner_case, codex_plugin, empty_skills_rp) == base
    assert ev.build_system_prompt(owner_case, codex_plain, clean_rp) == base
    assert ev.build_system_prompt(owner_case, claude_plugin, clean_rp) == base
    assert ev.build_system_prompt(owner_case, claude_plain, clean_rp) == base


def test_unsupported_production_arms_including_carbon_are_reported_explicitly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ev = load_eval_runner()
    configs, _, _ = ev.load_models()
    owner_case = make_case(ev, "owner")
    rp = ev.RolePrompt("Base.", "Skills.", "/tmp/pkg/cc_unichat/plugin", {"model": "gpt-6.3-astra"}, {}, {})

    # Carbon / Gemini has no production prompt composition in cc_unichat/run.py
    carbon = configs["carbon-xhigh"]
    carbon_reason = ev.production_arm_error(carbon)
    assert carbon_reason is not None
    assert "carbon-xhigh" in carbon_reason and "gemini" in carbon_reason and "gemini-4-carbon" in carbon_reason
    assert "claude" in carbon_reason and "codex" in carbon_reason
    with pytest.raises(ev.UnsupportedArmError, match="no production prompt composition"):
        ev.production_system_prompt(carbon, rp)

    carbon_plugin = ev.ModelConfig(
        name="carbon-plugin", cli="gemini", model="gemini-4-carbon", effort="high", plugin=True
    )
    with pytest.raises(ev.UnsupportedArmError, match="no production prompt composition"):
        ev.production_system_prompt(carbon_plugin, rp)

    # Profile with gemini model resolves to cli="gemini" (never falsely routed to Claude)
    gemini_rp = ev.RolePrompt(
        "Base.", "Skills.", "/tmp/pkg/cc_unichat/plugin", {"model": "gemini-4-carbon", "effort": "high"}, {}, {}
    )
    resolved_gemini = ev.effective_config(configs["shipped"], gemini_rp)
    assert resolved_gemini.cli == "gemini"
    with pytest.raises(ev.UnsupportedArmError, match="gemini-4-carbon"):
        ev.production_system_prompt(resolved_gemini, gemini_rp)

    # Eval-only Gemini invocation explicitly notes absence of a production Carbon prompt
    fake_bin = tmp_path / "bin"
    make_fake_bin(fake_bin, "gemini")
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin")
    _, _, gemini_notes = ev.prepare_invocation(
        owner_case, carbon, rp, tmp_path / "work-gemini", tmp_path / "meta-gemini", ""
    )
    assert any("no production prompt in cc_unichat/run.py" in n and "gemini" in n for n in gemini_notes)

    # Unknown CLI and mismatched CLI/model pairs fail explicitly in both helpers
    bad_arms = [
        ev.ModelConfig(name="unknown-cli", cli="cursor", model="gemini-4-neon", effort="high"),
        ev.ModelConfig(name="codex-with-fable", cli="codex", model="fable", effort="high"),
        ev.ModelConfig(name="claude-with-astra", cli="claude", model="gpt-6.3-astra", effort="medium"),
        ev.ModelConfig(name="claude-with-carbon", cli="claude", model="gemini-4-carbon", effort="high"),
    ]
    for bad in bad_arms:
        assert ev.production_arm_error(bad) is not None
        with pytest.raises(ev.UnsupportedArmError):
            ev.production_system_prompt(bad, rp)
        with pytest.raises(ev.UnsupportedArmError):
            ev.build_system_prompt(owner_case, bad, rp)
