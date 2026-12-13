from __future__ import annotations

import importlib.util
import json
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


def write_synthetic_package(
    root: Path,
    *,
    interface: str,
    owner_model: str,
    owner_plugin: bool,
    skills: dict[str, str],
) -> Path:
    """Create a minimal synthetic cc_unichat package for offline loader tests."""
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
