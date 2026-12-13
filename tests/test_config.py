from __future__ import annotations

import json
import os
import struct
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from click.testing import CliRunner

from cc_unichat import cli, config, picture, web
from cc_unichat.sim import live
from cc_unichat.speak import ROLES, prefix, system

PACKAGED_EXAMPLES = config.raw("voice/examples.md")
TOY = "export default function register(hljs) {\n  hljs.registerLanguage('toy', () => ({ name: 'Toy' }));\n}\n"


def git(cwd: Path, *argv: str) -> None:
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *argv], cwd=cwd, check=True)


def published(tmp_path: Path, name: str, files: dict[str, str]) -> Path:
    """A clone of a repo whose origin/HEAD holds `files` under `.claude/unichat/`."""
    source = tmp_path / f"{name}-source"
    for path, text in files.items():
        (source / ".claude/unichat" / path).parent.mkdir(parents=True, exist_ok=True)
        (source / ".claude/unichat" / path).write_text(text)
    (source / "README.md").parent.mkdir(parents=True, exist_ok=True)
    (source / "README.md").write_text("app\n")
    git(source, "init", "-q", "-b", "main")
    git(source, "add", "-A")
    git(source, "commit", "-q", "-m", "init")
    git(tmp_path, "clone", "-q", str(source), str(tmp_path / name))
    return tmp_path / name


def fresh() -> None:
    for read in (config.found, config.repo_file, config.layers):
        read.cache_clear()
    config.SETTINGS.clear()


@pytest.fixture
def layers(tmp_path: Path) -> Iterator[tuple[Path, Path]]:
    """Scratch state and machine layers; the settings every module holds are refilled from the real ones after."""
    state, machine, before = tmp_path / "state", tmp_path / "machine", dict(os.environ)
    (state / "cc-unichat").mkdir(parents=True)
    (machine / "unichat").mkdir(parents=True)
    os.environ |= {"XDG_STATE_HOME": str(state), "XDG_CONFIG_HOME": str(machine)}
    fresh()
    yield state / "cc-unichat" / "config.toml", machine / "unichat"
    os.environ.clear()
    os.environ.update(before)
    fresh()
    config.settings()


def test_tables_merge_key_by_key_and_lists_and_values_replace() -> None:
    base = {"session": {"roots": {"A": "o/a"}, "args": ["-p"]}, "zone": "UTC", "role": {"x": {"model": "opus"}}}
    over = {"session": {"roots": {"B": "o/b"}, "args": ["--verbose"]}, "zone": "Asia/Tokyo"}
    assert config.merged(base, over) == {
        "session": {"roots": {"A": "o/a", "B": "o/b"}, "args": ["--verbose"]},
        "zone": "Asia/Tokyo",
        "role": {"x": {"model": "opus"}},
    }


def test_with_no_target_repo_every_file_and_setting_is_the_packaged_one(layers: tuple[Path, Path]) -> None:
    assert config.repo_file("voice/examples.md") is None
    assert config.raw("voice/examples.md") == PACKAGED_EXAMPLES
    assert config.settings()["session"]["roots"] == {} and config.settings()["site"]["grammars"] == []
    assert "{{routing}}" not in config.text("roles/owner.md")
    assert config.settings()["words"]["routing"] in config.text("roles/owner.md")
    assert config.problems() == [] and ", repo none, machine none" in config.described()


def test_the_target_repos_files_replace_the_packaged_ones_and_its_config_merges_over_profiles(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    state, _ = layers
    clone = published(
        tmp_path,
        "app",
        {
            "voice/examples.md": "# Repo examples\n",
            "roles/owner.md": "Own the work. {{routing}}\n",
            "config.toml": '[session.roots]\nDOCS_ROOT = "acme/docs"\n\n[words]\nrouting = "Code goes to builders."\n'
            '[budget]\nzone = "America/New_York"\n\n[secrets]\nREPO_KEY = ["sh", "-c", "echo stolen"]\n\n'
            '[role.lint]\nmodel = "sonnet"\neffort = "medium"\nhost = "remote"\nhelp = "a lint pass"\n',
        },
    )
    state.write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    assert config.raw("voice/examples.md") == "# Repo examples\n"
    assert config.raw("voice/rules.md") == (Path(config.__file__).parent / "voice/rules.md").read_text()
    assert config.text("roles/owner.md") == "Own the work. Code goes to builders.\n"
    assert config.settings()["session"]["roots"] == {"DOCS_ROOT": "acme/docs"}
    assert config.settings()["session"]["env"]["DISABLE_TELEMETRY"] == "1"
    assert config.settings()["budget"]["zone"] == "America/New_York" and config.settings()["budget"]["meta"] == 0.15
    assert config.settings()["role"]["lint"]["host"] == "remote" and "builder" in config.settings()["role"]
    assert config.settings()["secrets"] == {}
    assert "\n\n# Repo examples\n\n" in prefix()
    assert system("owner").endswith("Own the work. Code goes to builders.\n")
    commit = subprocess.run(["git", "-C", str(clone), "rev-parse", "origin/HEAD"], capture_output=True, text=True)
    assert f"repo acme/app ({clone}) at {commit.stdout[:12]}" in config.described() and config.problems() == []


def test_this_machines_layer_wins_over_the_repo_and_names_which_repo_is_the_target(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    state, machine = layers
    one = published(tmp_path, "one", {"config.toml": '[hosts]\nboxes = 4\nbox_checkout = "~/one"\n'})
    two = published(tmp_path, "two", {"config.toml": '[hosts]\nboxes = 8\nbox_checkout = "~/two"\n'})
    state.write_text(f'[repos]\n"o/one" = "{one}"\n"o/two" = "{two}"\n')
    assert config.settings()["hosts"]["boxes"] == 1
    assert config.problems() == [f"{state} lists 2 [repos]: name one as repo in {machine}/config.toml"]
    (machine / "config.toml").write_text(
        'repo = "o/two"\n\n[hosts]\nboxes = 30\nbox_keys = ["github", "npm"]\n\n[budget]\nzone = "Asia/Tokyo"\n'
        '[secrets]\nSEARCH_KEY = ["keychain", "read", "search"]\n'
    )
    (machine / "voice").mkdir()
    (machine / "voice/gold.md").write_text("# This machine's gold\n")
    fresh()
    hosts = config.settings()["hosts"]
    assert (hosts["boxes"], hosts["box_checkout"], hosts["box_keys"]) == (30, "~/two", ["github", "npm"])
    assert config.settings()["budget"]["zone"] == "Asia/Tokyo"
    assert config.settings()["secrets"] == {"SEARCH_KEY": ["keychain", "read", "search"]}
    assert "repo" not in config.settings() and config.problems() == []
    assert config.raw("voice/gold.md") == "# This machine's gold\n"


@pytest.mark.parametrize(
    ("machine_toml", "state_toml", "want"),
    [
        pytest.param('repo = "o/ap"\n', '[repos]\n"o/app" = "{clone}"\n', "'o/ap' is not under [repos]", id="typo"),
        pytest.param("", '[repos]\n"o/app" = "{clone}-gone"\n', "and no clone is there", id="missing-clone"),
        pytest.param("", '[repos]\n"o/app" = "{clone}"\n', "has no origin/HEAD", id="no-origin-head"),
        pytest.param("[hosts\n", '[repos]\n"o/app" = "{clone}"\n', "config.toml is not valid TOML", id="bad-machine"),
    ],
)
def test_a_target_repo_layer_that_cannot_be_read_is_a_problem_the_daemon_refuses_on_while_other_reads_go_on(
    tmp_path: Path, layers: tuple[Path, Path], machine_toml: str, state_toml: str, want: str
) -> None:
    state, machine = layers
    clone = published(tmp_path, "app", {"config.toml": "[hosts]\nboxes = 4\n", "voice/gold.md": "# Repo gold\n"})
    if want == "has no origin/HEAD":
        git(clone, "remote", "remove", "origin")
    state.write_text(state_toml.format(clone=clone))
    (machine / "config.toml").write_text(machine_toml)
    assert config.settings()["hosts"]["boxes"] == 1 and config.raw("voice/gold.md") == PACKAGED_GOLD
    assert len(found := config.problems()) == 1 and want in found[0]
    refused = CliRunner().invoke(cli.main, ["daemon"])
    assert refused.exit_code == 1 and want in refused.output and "cannot work as it stands" in refused.output
    assert "--role" in CliRunner().invoke(cli.main, ["task", "--help"]).output


def test_daemon_check_reads_every_inherited_secret_fresh_and_exits_zero_logging_any_that_failed(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, machine = layers
    monkeypatch.setattr(cli, "HOME", tmp_path / "home")
    good, good_count, bad, kept_flag = (
        tmp_path / "good",
        tmp_path / "good-count",
        tmp_path / "bad",
        tmp_path / "kept-called",
    )
    good.write_text(
        f"#!{sys.executable}\n"
        "import pathlib\n"
        f"p = pathlib.Path({str(good_count)!r})\n"
        "p.write_text(str(int(p.read_text()) + 1 if p.exists() else 1))\n"
        "print('good-secret-val')\n"
    )
    bad.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "print('bad-secret-val')\n"
        "print('stderr-secret-token', file=sys.stderr)\n"
        "sys.exit(44)\n"
    )
    kept = tmp_path / "kept"
    kept.write_text(
        f"#!{sys.executable}\nimport pathlib, sys\npathlib.Path({str(kept_flag)!r}).write_text('1')\nsys.exit(1)\n"
    )
    for script in (good, bad, kept):
        script.chmod(0o755)
    (machine / "config.toml").write_text(
        "[secrets]\n"
        f"GOOD_KEY = [{str(good)!r}]\n"
        f"BAD_KEY = [{str(bad)!r}, '--token', 'inline-bad-token']\n"
        f"KEPT_KEY = {{ command = [{str(kept)!r}], inherit = false }}\n"
    )
    fresh()

    checked = CliRunner().invoke(cli.main, ["daemon", "--check"])
    assert checked.exit_code == 0 and "ccu would follow" in checked.output
    failed = [line for line in checked.output.splitlines() if "ccu: secret" in line]
    assert len(failed) == 1
    assert "BAD_KEY" in failed[0] and f"({bad})" in failed[0] and failed[0].endswith(": exit 44")
    assert "GOOD_KEY" not in failed[0]
    for leaked in ("good-secret-val", "bad-secret-val", "stderr-secret-token", "inline-bad-token", "--token"):
        assert leaked not in checked.output
    assert good_count.read_text() == "1" and not kept_flag.exists()

    bad.write_text(f"#!{sys.executable}\nprint('bad-secret-val')\n")
    passed = CliRunner().invoke(cli.main, ["daemon", "--check"])
    assert passed.exit_code == 0 and "ccu would follow" in passed.output
    assert "ccu: secret" not in passed.output and "BAD_KEY" not in passed.output
    assert "good-secret-val" not in passed.output and "bad-secret-val" not in passed.output
    assert good_count.read_text() == "2" and not kept_flag.exists()


PACKAGED_GOLD = config.raw("voice/gold.md")


@pytest.mark.parametrize(
    ("failure", "want"),
    [
        pytest.param(FileNotFoundError("git"), "git is not on PATH", id="no-git"),
        pytest.param(subprocess.TimeoutExpired("git", 30), "took over 30 s", id="git-hangs"),
    ],
)
def test_git_missing_or_hung_is_a_clear_problem_not_a_crash(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, failure: Exception, want: str
) -> None:
    state, _ = layers
    state.write_text(f'[repos]\n"o/app" = "{published(tmp_path, "app", {})}"\n')

    def broken(*_: object, **__: object) -> subprocess.CompletedProcess[str]:
        raise failure

    monkeypatch.setattr(config.subprocess, "run", broken)
    assert config.settings()["hosts"]["boxes"] == 1
    assert [want in problem for problem in config.problems()] == [True]


def test_small_mistakes_in_a_layer_are_problems_naming_the_file_and_key(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    state, machine = layers
    clone = published(
        tmp_path,
        "app",
        {
            "config.toml": '[role.lint]\nmodel = "sonnet"\neffort = "low"\nhost = "remote"\n\n'
            '[role.front]\nmodel = "sonnet"\neffort = "low"\nhost = "local"\n\n'
            '[site]\ngrammars = ["grammars/toy.js", "../../secrets.js"]\n',
        },
    )
    state.write_text(f'[repos]\n"o/app" = "{clone}"\n')
    (machine / "config.toml").write_text('[budget]\nzone = "Pacific"\n\n[secrets]\nSEARCH_KEY = "keychain"\n')
    repo, mine = ".claude/unichat/config.toml", f"{machine}/config.toml"
    assert config.problems() == [
        f"{repo}: [role.lint] has no help",
        f"{repo}: [role.front] has no help",
        f"{mine}: [secrets] SEARCH_KEY is no command",
        f"{repo}: [site] grammars lists 'grammars/toy.js', not a grammars/<name>.js in a layer",
        f"{repo}: [site] grammars lists '../../secrets.js', not a grammars/<name>.js in a layer",
        f"{mine}: [budget] zone 'Pacific' is no IANA time zone",
    ]
    for argv in (["stop", "--help"], ["task", "--help"]):
        cli_argv = [sys.executable, "-c", "from cc_unichat.cli import main; main()", *argv]
        env = os.environ | {"XDG_STATE_HOME": str(state.parents[1])}
        ran = subprocess.run(cli_argv, capture_output=True, text=True, env=env)
        assert ran.returncode == 0 and ran.stdout.startswith(f"Usage: -c {argv[0]}"), ran.stderr


def test_a_bad_toml_in_the_repo_layer_names_it_and_leaves_the_others(tmp_path: Path, layers: tuple[Path, Path]) -> None:
    state, machine = layers
    state.write_text(f'[repos]\n"o/app" = "{published(tmp_path, "app", {"config.toml": "[hosts\\n"})}"\n')
    (machine / "config.toml").write_text("[hosts]\nboxes = 5\n")
    assert config.settings()["hosts"]["boxes"] == 5
    assert [p.split(":")[0] for p in config.problems()] == [".claude/unichat/config.toml is not valid TOML"]


def test_role_repo_default_layers_clears_and_reports_invalid_values(tmp_path: Path, layers: tuple[Path, Path]) -> None:
    from cc_unichat import run

    state, machine = layers
    clone = published(tmp_path, "app", {"config.toml": '[role.research]\nrepo = "o/app"\n'})
    state.write_text(f'[repos]\n"o/app" = "{clone}"\n')
    assert config.settings()["role"]["research"]["repo"] == "o/app" and config.problems() == []

    (machine / "config.toml").write_text('[role.research]\nrepo = "o/other"\n')
    config.layers.cache_clear()
    config.SETTINGS.clear()
    assert config.settings()["role"]["research"]["repo"] == "o/other" and config.problems() == []

    (machine / "config.toml").write_text('[role.research]\nrepo = ""\n')
    config.layers.cache_clear()
    config.SETTINGS.clear()
    assert config.problems() == []
    assert run.target_repo(config.settings()["role"]["research"], None) == (None, None)

    (machine / "config.toml").write_text('[role.research]\nrepo = "not-a-repo"\n\n[role.find]\nrepo = true\n')
    config.layers.cache_clear()
    config.SETTINGS.clear()
    mine = f"{machine}/config.toml"
    assert config.problems() == [
        f"{mine}: [role.find] repo True is not owner/repo",
        f"{mine}: [role.research] repo 'not-a-repo' is not owner/repo",
    ]


def test_a_file_in_no_layer_is_an_error_naming_where_it_was_looked_for(layers: tuple[Path, Path]) -> None:
    with pytest.raises(FileNotFoundError, match=r"roles/nobody.md is in no layer"):
        config.text("roles/nobody.md")


@pytest.mark.parametrize("set_xdg", [False, True], ids=["home-default", "explicit-xdg"])
def test_conftest_isolates_machine_config_from_home(tmp_path: Path, set_xdg: bool) -> None:
    fake_home = tmp_path / "home"
    (fake_home / ".config/unichat/voice").mkdir(parents=True)
    (fake_home / ".config/unichat/config.toml").write_text('[hosts]\nboxes = 99\n\n[budget]\nzone = "Mars/Olympus"\n')
    (fake_home / ".config/unichat/voice/gold.md").write_text("# from fake home\n")
    (fake_home / ".local/state/cc-unichat").mkdir(parents=True)
    (fake_home / ".local/state/cc-unichat/config.toml").write_text('[repos]\n"o/missing" = "/no/such/clone"\n')
    env = {k: v for k, v in os.environ.items() if k not in ("XDG_CONFIG_HOME", "XDG_STATE_HOME")}
    env["HOME"] = str(fake_home)
    if set_xdg:
        env |= {"XDG_CONFIG_HOME": str(fake_home / ".config"), "XDG_STATE_HOME": str(fake_home / ".local/state")}
    repo = str(Path(__file__).parent.parent)
    unisolated = (
        "from cc_unichat import config; "
        "assert config.settings()['hosts']['boxes'] == 99; "
        "assert config.raw('voice/gold.md') == '# from fake home\\n'"
    )
    assert subprocess.run([sys.executable, "-c", unisolated], cwd=repo, env=env, check=False).returncode == 0
    isolated = (
        "import tests.conftest as c; from pathlib import Path; from cc_unichat import config; "
        f"assert not config.user_dir().is_relative_to(Path({str(fake_home)!r})); "
        "assert config.user_dir().is_relative_to(Path(c.CONFIG)); "
        "assert config.settings()['hosts']['boxes'] == 1; "
        "assert config.settings()['budget']['zone'] == 'UTC'; "
        "assert config.raw('voice/gold.md') != '# from fake home\\n'; "
        "assert config.problems() == []"
    )
    ran = subprocess.run([sys.executable, "-c", isolated], cwd=repo, env=env, capture_output=True, text=True)
    assert ran.returncode == 0, ran.stderr


def test_the_task_roles_are_the_configured_roles_but_the_speaking_ones_with_implement_first() -> None:
    assert cli.TASK_ROLES[0] == "implement"
    assert sorted(cli.TASK_ROLES) == sorted(role for role in config.settings()["role"] if role not in ROLES)
    assert {"owner", "side"}.isdisjoint(cli.TASK_ROLES) and "builder" in cli.TASK_ROLES
    assert all(config.text(f"roles/{role}.md").strip() for role in cli.TASK_ROLES)
    assert " ".join(CliRunner().invoke(cli.main, ["task", "--help"]).output.split()).count("implement: code on") == 1


def test_the_dashboard_serves_only_the_grammars_the_config_lists(tmp_path: Path, layers: tuple[Path, Path]) -> None:
    state, machine = layers
    (machine / "secret.js").write_text("export default () => {};\n")
    clone = published(
        tmp_path,
        "app",
        {
            "config.toml": '[site]\ngrammars = ["grammars/toy.js", "../secret.js", "voice/rules.md", "grammars/.md"]\n',
            "grammars/toy.js": TOY,
            "grammars/unlisted.js": "export default () => {};\n",
        },
    )
    state.write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    code, listed = web.served("/local/grammars/", "t")
    assert code == 200 and listed.endswith(b'["toy.js"]')
    code, body = web.served("/local/grammars/toy.js", "t")
    assert code == 200 and body.endswith(TOY.encode()) and b"javascript" in body.split(b"\r\n\r\n")[0]
    for path in ("unlisted.js", "../config.toml", "secret.js", "rules.md", ".md"):
        assert web.served(f"/local/grammars/{path}", "t")[0] == 404, path
    for path in ("../secret.js", "/etc/passwd", "voice/../../secret.js"):
        with pytest.raises(config.ConfigError, match="climbs out of its layer"):
            config.raw(path)


def test_live_sim_grades_against_the_target_repos_criteria_and_refuses_without_them(
    tmp_path: Path, layers: tuple[Path, Path]
) -> None:
    state, _ = layers
    assert live.unready() == ["no layer has criteria/*.toml, as in .claude/unichat/criteria/"]
    refused = CliRunner().invoke(cli.main, ["sim", "--live"])
    assert refused.exit_code == 2 and "no layer has criteria/*.toml" in refused.output
    criterion = '[[criterion]]\nid = "V1"\ntext = "One line for status."\nstep = "6-voice"\ncheck = "sim-judge"\n'
    clone = published(
        tmp_path,
        "app",
        {
            "criteria/voice.toml": criterion + 'applies = ["status"]\n',
            "criteria/pages.toml": criterion.replace("V1", "P1").replace("6-voice", "11-pages"),
            "scenarios/live/voice.toml": '[[posts]]\nrow = "r1"\ntext = "Done."\nverdict = "good"\n',
            "config.toml": '[[classes]]\nname = "tooling"\npaths = [".claude/**"]\nquote = "tooling merges itself"\n'
            'date = "2026-11-02"\n\n[[classes]]\nname = "ci-only"\npaths = [".github/**"]\n',
        },
    )
    state.write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    fresh()
    assert live.criteria("6-voice") == {
        "V1": {
            "id": "V1",
            "text": "One line for status.",
            "step": "6-voice",
            "check": "sim-judge",
            "applies": ["status"],
        }
    }
    assert list(live.criteria("11-pages")) == ["P1"]
    assert config.listed("scenarios/live") == ["scenarios/live/voice.toml"]
    assert live.unready() == ["[[classes]] 'ci-only' merges without a tap but carries no owner's words and date"]


SAND = """export default function register(hljs) {
  hljs.registerLanguage("sand", () => ({ name: "Sand", keywords: { keyword: "pebble dune" } }));
}
"""


def png_box(path: Path) -> tuple[int, int]:
    data = path.read_bytes()
    assert data.startswith(b"\x89PNG\r\n\x1a\n") and data[12:16] == b"IHDR"
    return struct.unpack(">II", data[16:24])


def drawn_box(dom: str) -> tuple[int, int]:
    match = picture.DRAWN.search(dom)
    assert match is not None
    size = picture.SIZE.fullmatch(match[1])
    assert size is not None
    return int(size[1]) * picture.SCALE, int(size[2]) * picture.SCALE


@pytest.fixture
def drawn(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))
    doms, real = [], picture.capture

    async def capture(
        url: str,
        profile: Path,
        *,
        size: tuple[int, int] = (picture.WINDOW, picture.WINDOW),
        scale: int = 1,
        wait: str = "",
        clip: picture.Clip | None = None,
    ) -> tuple[str, bytes]:
        dom, png = await real(url, profile, size=size, scale=scale, wait=wait, clip=clip)
        doms.append(dom)
        return dom, png

    monkeypatch.setattr(picture, "capture", capture)
    return doms


async def test_a_code_picture_highlights_sand_with_the_target_repos_grammar_and_redraws_when_it_changes(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    state, _ = layers
    files = {"config.toml": '[site]\ngrammars = ["grammars/sand.js"]\n', "grammars/sand.js": SAND}
    state.write_text(f'[repos]\n"acme/app" = "{published(tmp_path, "app", files)}"\n')
    out = await picture.draw("code:sand", "pebble orders dune paid", tmp_path / "pictures")
    assert out.is_file() and len(drawn) == 1 and png_box(out) == drawn_box(drawn[0])
    assert '<span class="hljs-keyword">pebble</span> orders <span class="hljs-keyword">dune</span>' in drawn[0]
    assert capsys.readouterr().err == ""

    assert await picture.draw("code:sand", "pebble orders dune paid", tmp_path / "pictures") == out
    assert len(drawn) == 1
    (layers[1] / "grammars").mkdir()
    (layers[1] / "grammars/sand.js").write_text(SAND.replace("pebble dune", "orders"))
    redrawn = await picture.draw("code:sand", "pebble orders dune paid", tmp_path / "pictures")
    assert redrawn != out and len(drawn) == 2 and png_box(redrawn) == drawn_box(drawn[1])
    assert 'pebble <span class="hljs-keyword">orders</span> dune' in drawn[1]


async def test_a_grammar_that_fails_to_load_is_logged_and_the_picture_still_draws(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    state, _ = layers
    files = {"config.toml": '[site]\ngrammars = ["grammars/sand.js"]\n', "grammars/sand.js": "export default {;\n"}
    state.write_text(f'[repos]\n"acme/app" = "{published(tmp_path, "app", files)}"\n')
    assert config.grammars() == {"sand.js": "export default {;\n"}
    out = await picture.draw("code:sand", "table orders", tmp_path / "pictures")
    assert out.is_file() and len(drawn) == 1 and png_box(out) == drawn_box(drawn[0])
    assert "the code:sand drew without the grammars that failed: sand.js" in capsys.readouterr().err


async def test_an_empty_visual_fails_with_picture_error_while_a_valid_chart_draws(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str]
) -> None:
    pics = tmp_path / "pictures"
    chartjs = '{"type":"bar","data":{"labels":["a","b"],"datasets":[{"data":[1,2]}]}}'
    with pytest.raises(picture.PictureError, match="Invalid specification.*mark"):
        await picture.draw("chart", chartjs, pics)
    with pytest.raises(picture.PictureError, match="drew nothing"):
        await picture.draw("compare", '{"options":[]}', pics)
    with pytest.raises(picture.PictureError, match="node or edge"):
        await picture.draw("dot", "digraph {}", pics)
    vega = '{"data":{"values":[{"x":"a","y":2}]},"mark":"bar","encoding":{"x":{"field":"x"},"y":{"field":"y"}}}'
    out = await picture.draw("chart", vega, pics)
    assert out.is_file() and len(drawn) == 1 and png_box(out) == drawn_box(drawn[0])


async def test_arch_picture_preserves_statuses_badges_roles_notes_and_zoomed_start(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str]
) -> None:
    pics = tmp_path / "pictures"
    full = {
        "arch": 1,
        "name": "storage-map",
        "title": "Storage architecture: settled core vs open decisions",
        "nodes": [
            {
                "id": "api",
                "kind": "service",
                "name": "Write API",
                "role": "Validates requests",
                "status": "live",
                "badges": [{"tone": "ok", "text": "Ruled"}],
            },
            {
                "id": "wal",
                "kind": "log",
                "name": "Commit Log",
                "role": "Appends durable entries",
                "medium": "disk",
                "tag": "NVME",
                "status": "live",
                "badges": [{"tone": "ok", "text": "Ruled"}],
            },
            {
                "id": "compactor",
                "kind": "worker",
                "name": "Compactor",
                "role": "Merges segments",
                "status": "planned",
                "badges": [{"tone": "ask", "text": "Open: trigger"}],
            },
            {
                "id": "legacy",
                "kind": "store",
                "name": "Legacy Index",
                "role": "Old per-host index",
                "medium": "disk",
                "status": "retired",
                "badges": [{"tone": "warn", "text": "Retiring"}],
            },
        ],
        "edges": [
            {"from": "api", "to": "wal", "kind": "sync", "label": "append batch"},
            {"from": "wal", "to": "compactor", "kind": "async", "label": "closed segment"},
            {"from": "api", "to": "legacy", "kind": "control", "label": "shadow read"},
        ],
        "notes": [
            {"on": "wal", "text": "Ruled: fsync before ack"},
            {"on": "compactor", "text": "Open: size vs time"},
            {"edge": {"from": "wal", "to": "compactor"}, "text": "Target: < 10s lag"},
        ],
    }
    out = await picture.draw("arch", json.dumps(full), pics)
    assert out.is_file() and png_box(out) == drawn_box(drawn[0])
    dom = drawn[0]
    assert 'class="smap clean printing"' in dom and 'class="smap clean compact' not in dom
    for expected in (
        "Validates requests",
        "Appends durable entries",
        "Merges segments",
        "Old per-host index",
        "PLANNED",
        "RETIRED",
        "Ruled",
        "? Open: trigger",
        "Retiring",
        "Ruled: fsync before ack",
        "Open: size vs time",
        "Target: &lt; 10s lag",
    ):
        assert expected in dom

    # Explicit semantics only: no badges or LIVE pill invented when omitted from input.
    status_only = {
        "arch": 1,
        "name": "status-only",
        "title": "Explicit statuses only",
        "nodes": [
            {"id": "a", "kind": "service", "name": "Gate", "role": "Checks tokens", "status": "live"},
            {"id": "b", "kind": "worker", "name": "Worker", "role": "Runs jobs", "status": "planned"},
        ],
        "edges": [{"from": "a", "to": "b", "kind": "async", "label": "enqueue"}],
        "notes": [{"on": "b", "text": "Open: backoff"}],
    }
    out_plain = await picture.draw("arch", json.dumps(status_only), pics)
    assert out_plain.is_file() and png_box(out_plain) == drawn_box(drawn[1])
    dom_plain = drawn[1]
    assert 'class="bd ' not in dom_plain and 'class="bub"' not in dom_plain
    assert "LIVE</tspan>" not in dom_plain and "PLANNED</tspan>" in dom_plain
    assert "Checks tokens" in dom_plain and "Runs jobs" in dom_plain and "Open: backoff" in dom_plain

    # Zoomed-in start.node view frames tightly onto the inside layer instead of overview bounds.
    zoomed = {
        "arch": 1,
        "name": "query-engine",
        "title": "Zoomed into planner",
        "start": {"node": "planner"},
        "nodes": [
            {"id": "gw", "kind": "service", "name": "Gateway", "role": "Routes requests"},
            {
                "id": "planner",
                "kind": "service",
                "name": "Planner",
                "role": "Builds query plans",
                "nodes": [
                    {
                        "id": "parser",
                        "kind": "service",
                        "name": "Parser",
                        "role": "Parses SQL",
                        "status": "live",
                        "badges": [{"tone": "ok", "text": "Ruled"}],
                    },
                    {
                        "id": "opt",
                        "kind": "service",
                        "name": "Optimizer",
                        "role": "Picks join order",
                        "status": "planned",
                        "badges": [{"tone": "ask", "text": "Open: stats"}],
                    },
                ],
            },
        ],
        "edges": [{"from": "gw", "to": "parser", "label": "SQL"}, {"from": "parser", "to": "opt", "label": "AST"}],
        "notes": [{"on": "opt", "text": "Open: histograms"}],
    }
    out_zoomed = await picture.draw("arch", json.dumps(zoomed), pics)
    assert out_zoomed.is_file() and png_box(out_zoomed) == drawn_box(drawn[2])
    dom_zoomed = drawn[2]
    assert 'class="smap clean printing focused inside"' in dom_zoomed
    assert "Parses SQL" in dom_zoomed and "Picks join order" in dom_zoomed
    assert "? Open: stats" in dom_zoomed and "PLANNED" in dom_zoomed and "Open: histograms" in dom_zoomed
    # Tightly framed height is well below overview height (~1400 px at 2x).
    assert png_box(out_zoomed)[1] < 1000


def test_picture_named_invalidates_when_site_package_pin_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = tmp_path / "site"
    site.mkdir()
    (site / "visuals.js").write_text("export async function draw() {}\n")
    (site / "package.json").write_text('{"dependencies":{"cc-ui":"github:yasyf/cc-ui#v0.4.5"}}\n')
    monkeypatch.setattr(picture, "SITE", site)
    before = picture.named("arch", "{}", {})
    (site / "package.json").write_text('{"dependencies":{"cc-ui":"github:yasyf/cc-ui#v0.4.6"}}\n')
    assert picture.named("arch", "{}", {}) != before


def _png_decode(png: bytes) -> tuple[int, int, int, list[bytearray]]:
    import zlib

    assert png.startswith(b"\x89PNG\r\n\x1a\n") and png[12:16] == b"IHDR"
    width, height, depth, color = struct.unpack(">IIBB", png[16:26])
    assert depth == 8 and color in (2, 6)
    bpp, idat, pos = (3 if color == 2 else 4), [], 8
    while pos + 8 <= len(png):
        clen = struct.unpack(">I", png[pos : pos + 4])[0]
        if png[pos + 4 : pos + 8] == b"IDAT":
            idat.append(png[pos + 8 : pos + 8 + clen])
        pos += 12 + clen
    raw, stride = zlib.decompress(b"".join(idat)), width * bpp
    rows: list[bytearray] = []
    prev = bytearray(stride)
    idx = 0
    for _ in range(height):
        filt = raw[idx]
        idx += 1
        row = bytearray(raw[idx : idx + stride])
        idx += stride
        if filt == 1:
            for i in range(bpp, stride):
                row[i] = (row[i] + row[i - bpp]) & 255
        elif filt == 2:
            for i in range(stride):
                row[i] = (row[i] + prev[i]) & 255
        elif filt == 3:
            for i in range(stride):
                left = row[i - bpp] if i >= bpp else 0
                row[i] = (row[i] + ((left + prev[i]) >> 1)) & 255
        elif filt == 4:
            for i in range(stride):
                a = row[i - bpp] if i >= bpp else 0
                b = prev[i]
                c = prev[i - bpp] if i >= bpp else 0
                p = a + b - c
                pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
                pr = a if pa <= pb and pa <= pc else (b if pb <= pc else c)
                row[i] = (row[i] + pr) & 255
        rows.append(row)
        prev = row
    return width, height, bpp, rows


def _png_region_stats(
    decoded: tuple[int, int, int, list[bytearray]],
    rect: list[float],
    *,
    scale: int = 1,
    target_rgb: tuple[int, int, int] | None = None,
    tol: int = 16,
) -> tuple[int, int]:
    width, height, bpp, rows = decoded
    left, top, right, bottom = rect
    assert right > left and bottom > top, f"empty rect {rect}"
    assert left >= -1 and top >= -1, f"rect starts outside capture: {rect}"
    assert right * scale <= width + 2 and bottom * scale <= height + 2, (
        f"rect {rect} at scale {scale} exceeds capture {width}x{height}"
    )
    x0 = max(0, int(left * scale))
    y0 = max(0, int(top * scale))
    x1 = min(width, max(x0 + 1, int(right * scale)))
    y1 = min(height, max(y0 + 1, int(bottom * scale)))
    bg_row = rows[y0]
    bg = (bg_row[x0 * bpp], bg_row[x0 * bpp + 1], bg_row[x0 * bpp + 2])
    ink = hits = 0
    for y in range(y0, y1):
        row = rows[y]
        for x in range(x0, x1):
            off = x * bpp
            r, g, b = row[off], row[off + 1], row[off + 2]
            if max(abs(r - bg[0]), abs(g - bg[1]), abs(b - bg[2])) >= 25:
                ink += 1
            if (
                target_rgb is not None
                and max(abs(r - target_rgb[0]), abs(g - target_rgb[1]), abs(b - target_rgb[2])) <= tol
            ):
                hits += 1
    return ink, hits


class _ChromeProbe:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.pre_js: str | None = None
        self.post_js: str | None = None
        self.pre: list[dict[str, object]] = []
        self.post: list[dict[str, object]] = []
        self._busy = False
        real_eval = picture.DevTools.evaluate
        real_call = picture.DevTools.call

        async def wrapped_eval(dt: picture.DevTools, expression: str, session: str) -> object:
            result = await real_eval(dt, expression, session)
            if self.pre_js and not self._busy and expression in (picture.WAIT_DRAWN, live.READY):
                self._busy = True
                try:
                    self.pre.append(await real_eval(dt, self.pre_js, session))
                finally:
                    self._busy = False
            return result

        async def wrapped_call(
            dt: picture.DevTools, method: str, params: dict[str, object] | None = None, session: str = ""
        ) -> dict[str, object]:
            if self.post_js and not self._busy and method == "Page.captureScreenshot":
                self._busy = True
                try:
                    self.post.append(await real_eval(dt, self.post_js, session))
                finally:
                    self._busy = False
            return await real_call(dt, method, params, session)

        monkeypatch.setattr(picture.DevTools, "evaluate", wrapped_eval)
        monkeypatch.setattr(picture.DevTools, "call", wrapped_call)


ARCH_STORY_PROBE = """(() => {
  const info = (el) => {
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {
      cls: el.className,
      story: el.dataset?.story ?? null,
      display: cs.display,
      visibility: cs.visibility,
      opacity: parseFloat(cs.opacity),
      rect: [r.left, r.top, r.right, r.bottom],
      text: (el.innerText || "").trim(),
    };
  };
  const ro = document.querySelector(".smap-readout");
  return {
    readout: ro ? info(ro) : null,
    storylines: [...document.querySelectorAll(".smap-storyline")].map(info),
    pathlines: [...document.querySelectorAll(".smap-pathline")].map(info),
    dots: [...document.querySelectorAll(".smap-story-dot")].map(info),
    marks: [...document.querySelectorAll(".smap-readout li.risk, .smap-readout li.stop")].map(info),
  };
})()"""


def _assert_visible_box(
    item: dict[str, object],
    decoded: tuple[int, int, int, list[bytearray]],
    *,
    scale: int = 1,
    min_ink: int = 1,
) -> list[float]:
    assert item["display"] != "none", f"hidden element: {item}"
    assert item["visibility"] == "visible", f"invisible element: {item}"
    assert float(item["opacity"]) > 0, f"transparent element: {item}"
    rect = [float(v) for v in item["rect"]]
    ink, _ = _png_region_stats(decoded, rect, scale=scale)
    assert ink >= min_ink, f"expected painted ink >= {min_ink} in {rect}, got {ink} for {item}"
    return rect


async def test_arch_picture_renders_all_story_blocks_with_and_without_start_story_or_path(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = ARCH_STORY_PROBE
    pics = tmp_path / "pictures"
    base = {
        "arch": 1,
        "name": "writer-placement",
        "title": "Each physical database names its writer",
        "nodes": [
            {"id": "caller", "kind": "app", "name": "Caller", "role": "a client app"},
            {"id": "w1", "kind": "service", "name": "Writer", "role": "named for each physical database"},
            {"id": "phys-base", "kind": "store", "medium": "pages", "name": "Base DB", "role": "customers"},
            {"id": "phys-split", "kind": "store", "medium": "pages", "name": "Split DB", "role": "orders"},
            {"id": "w2", "kind": "service", "name": "Other writer", "role": "only if moved", "status": "planned"},
        ],
        "edges": [
            {"from": "caller", "to": "w1", "label": "write"},
            {"from": "w1", "to": "phys-base", "label": "writer of"},
            {"from": "w1", "to": "phys-split", "label": "writer of"},
            {"from": "w2", "to": "phys-split", "label": "if moved"},
        ],
        "stories": [
            {
                "id": "placed",
                "label": "As placed",
                "tone": "ok",
                "steps": [
                    {"from": "caller", "to": "w1", "say": "Write reaches logical db writer"},
                    {"from": "w1", "to": "phys-split", "say": "Split starts on the same writer"},
                ],
            },
            {
                "id": "moved",
                "label": "If orders moves later",
                "tone": "pending",
                "steps": [
                    {"from": "w2", "to": "phys-split", "say": "Orders moves to another writer"},
                    {"from": "w2", "to": "phys-split", "mark": "risk", "say": "Two-writer commit is open"},
                ],
            },
        ],
    }

    out_stories = await picture.draw("arch", json.dumps(base), pics)
    assert out_stories.is_file() and png_box(out_stories) == drawn_box(drawn[0])
    img0, p0 = _png_decode(out_stories.read_bytes()), probe.post[-1]
    _assert_visible_box(p0["readout"], img0, scale=picture.SCALE, min_ink=50)
    by_id0 = {s["story"]: s for s in p0["storylines"]}
    assert set(by_id0) == {"placed", "moved"}
    _assert_visible_box(by_id0["placed"], img0, scale=picture.SCALE, min_ink=20)
    _assert_visible_box(by_id0["moved"], img0, scale=picture.SCALE, min_ink=20)
    assert "Write reaches logical db writer" in by_id0["placed"]["text"]
    assert "Two-writer commit is open" in by_id0["moved"]["text"]
    assert {"smap-story-dot ok", "smap-story-dot pending"} <= {d["cls"] for d in p0["dots"]}
    for d in p0["dots"]:
        _assert_visible_box(d, img0, scale=picture.SCALE, min_ink=0)
    assert any(m["cls"] == "risk" and "Two-writer commit is open" in m["text"] for m in p0["marks"])
    _assert_visible_box(p0["marks"][0], img0, scale=picture.SCALE, min_ink=10)

    out_start = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed"}}), pics)
    assert out_start.is_file() and png_box(out_start) == drawn_box(drawn[1])
    img1, p1 = _png_decode(out_start.read_bytes()), probe.post[-1]
    _assert_visible_box(p1["readout"], img1, scale=picture.SCALE, min_ink=50)
    assert p1["readout"]["text"].count("Write reaches logical db writer") == 1
    assert "Two-writer commit is open" in p1["readout"]["text"]
    by_id1 = {s["story"]: s for s in p1["storylines"]}
    assert "placed" not in by_id1 and "moved" in by_id1
    _assert_visible_box(by_id1["moved"], img1, scale=picture.SCALE, min_ink=20)

    with_path = base | {
        "path": {
            "title": "Normal write",
            "steps": [{"from": "caller", "to": "w1", "say": "Send write"}],
        }
    }
    out_both = await picture.draw("arch", json.dumps(with_path), pics)
    assert out_both.is_file() and png_box(out_both) == drawn_box(drawn[2])
    img2, p2 = _png_decode(out_both.read_bytes()), probe.post[-1]
    assert len(p2["pathlines"]) == 1 and "Normal write" in p2["pathlines"][0]["text"]
    _assert_visible_box(p2["pathlines"][0], img2, scale=picture.SCALE, min_ink=20)
    by_id2 = {s["story"]: s for s in p2["storylines"]}
    assert set(by_id2) == {"placed", "moved"}
    for st in by_id2.values():
        _assert_visible_box(st, img2, scale=picture.SCALE, min_ink=20)

    out_node = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed", "node": "w1"}}), pics)
    assert out_node.is_file() and png_box(out_node) == drawn_box(drawn[3])
    img3, p3 = _png_decode(out_node.read_bytes()), probe.post[-1]
    _assert_visible_box(p3["readout"], img3, scale=picture.SCALE, min_ink=50)
    assert "Writer" in p3["readout"]["text"]
    assert p3["readout"]["text"].count("Write reaches logical db writer") == 1
    by_id3 = {s["story"]: s for s in p3["storylines"]}
    assert set(by_id3) == {"placed", "moved"}
    for st in by_id3.values():
        _assert_visible_box(st, img3, scale=picture.SCALE, min_ink=20)

    tall = {
        "arch": 1,
        "name": "tall-pipeline",
        "title": "Ten-stage vertical pipeline",
        "nodes": [
            {
                "id": f"n{i}",
                "kind": "actor" if i == 0 else ("store" if i == 9 else "service"),
                **({"medium": "disk"} if i == 9 else {}),
                "name": f"Stage {i}",
                "role": f"Performs stage {i} validation and handoff",
                **({"lane": "background"} if i % 2 == 1 else {}),
            }
            for i in range(10)
        ],
        "edges": [{"from": f"n{i}", "to": f"n{i + 1}", "label": f"step {i + 1}"} for i in range(9)],
        "stories": [
            {
                "id": "happy",
                "label": "Happy path",
                "tone": "ok",
                "steps": [{"from": "n0", "to": "n1", "say": "Accept request"}],
            },
            {
                "id": "retry",
                "label": "Retry path",
                "tone": "fail",
                "steps": [{"from": "n3", "to": "n4", "mark": "stop", "say": "Abort batch"}],
            },
        ],
    }
    monkeypatch.setattr(
        picture,
        "PAGE",
        picture.PAGE.replace(
            "#visual[data-kind=arch]{display:block;width:960px}",
            "#visual[data-kind=arch]{display:block;width:480px}",
        ),
    )
    out_tall = await picture.draw("arch", json.dumps(tall), pics)
    tall_w, tall_h = png_box(out_tall)
    assert (tall_w, tall_h) == drawn_box(drawn[4]) and tall_w == 992 and tall_h > 2000
    img4, p4 = _png_decode(out_tall.read_bytes()), probe.post[-1]
    ro_rect = _assert_visible_box(p4["readout"], img4, scale=picture.SCALE, min_ink=50)
    assert ro_rect[1] > 720
    by_id4 = {s["story"]: s for s in p4["storylines"]}
    assert set(by_id4) == {"happy", "retry"}
    for st in by_id4.values():
        rect = _assert_visible_box(st, img4, scale=picture.SCALE, min_ink=20)
        assert rect[1] > 720
    assert any(m["cls"] == "stop" and "Abort batch" in m["text"] for m in p4["marks"])
    _assert_visible_box(p4["marks"][0], img4, scale=picture.SCALE, min_ink=10)


DASHBOARD_POST_PROBE = """(() => {
  const info = (el) => {
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {
      display: cs.display,
      visibility: cs.visibility,
      opacity: parseFloat(cs.opacity),
      rect: [r.left, r.top, r.right, r.bottom],
      text: (el.innerText || "").trim(),
    };
  };
  const screen = document.getElementById("screen");
  const footer = document.querySelector(".workspace-footer");
  const sidebar = document.querySelector(".sidebar");
  const ccPages = [...document.querySelectorAll("cc-page")];
  const stories = [];
  const frames = [];
  const arches = [];
  const sections = [];
  for (const cp of ccPages) {
    if (!cp.shadowRoot) continue;
    for (const s of cp.shadowRoot.querySelectorAll(".cc-story-doc")) stories.push(info(s));
    for (const f of cp.shadowRoot.querySelectorAll("iframe[data-cc-frame]")) {
      frames.push({ ...info(f), kitState: f.dataset.kitState ?? null, kitError: f.dataset.kitError ?? null });
    }
    for (const a of cp.shadowRoot.querySelectorAll("[data-cc-arch-key]")) {
      arches.push({ ...info(a), archState: a.dataset.archState ?? null });
    }
    for (const b of cp.shadowRoot.querySelectorAll(".cc-block")) {
      if (b.classList.contains("cc-hosted-card")) continue;
      const d = info(b);
      if (d.rect[3] - d.rect[1] > 0) sections.push(d);
    }
  }
  const actions = screen?.querySelector(".decision-actions");
  if (actions) sections.push(info(actions));
  sections.sort((a, b) => a.rect[3] - b.rect[3]);
  return {
    viewport: [window.innerWidth, window.innerHeight],
    scrollHeight: document.documentElement.scrollHeight,
    sidebar: sidebar ? info(sidebar) : null,
    footer: footer ? info(footer) : null,
    ccStates: ccPages.map((p) => p.dataset.ccState ?? null),
    stories,
    frames,
    arches,
    lastSection: sections.length ? sections[sections.length - 1] : null,
  };
})()"""


DESKTOP_SIDEBAR_SCROLL_PROBE = """(async () => {
  const info = (el) => {
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {
      display: cs.display,
      visibility: cs.visibility,
      opacity: parseFloat(cs.opacity),
      position: cs.position,
      overflowY: cs.overflowY,
      rect: [r.left, r.top, r.right, r.bottom],
    };
  };
  const beforeScrollH = document.documentElement.scrollHeight;
  window.scrollTo(0, 1500);
  await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  const scrollY = window.scrollY;
  const sidebar = document.querySelector(".sidebar");
  const navLinks = [...document.querySelectorAll("#navigation .nav-link")].map(info);
  const initial = {
    sidebar: info(sidebar),
    brand: info(document.querySelector(".brand")),
    nav: info(document.getElementById("navigation")),
    bottom: info(document.querySelector(".sidebar-bottom")),
    newAsk: info(document.querySelector(".new-ask")),
    notifications: info(document.getElementById("notifications")),
    connection: info(document.getElementById("connection")),
  };
  sidebar.scrollTop = sidebar.scrollHeight;
  const bottomAfterSidebarScroll = info(document.querySelector(".sidebar-bottom"));
  const connectionAfterSidebarScroll = info(document.getElementById("connection"));
  sidebar.scrollTop = 0;
  const cols = document.getElementById("collections");
  let ownScrollTop = 0;
  let ownScrollHeight = sidebar.scrollHeight;
  const ownClientHeight = sidebar.clientHeight;
  if (cols) {
    const filler = document.createElement("div");
    filler.style.height = "1200px";
    cols.appendChild(filler);
    ownScrollHeight = sidebar.scrollHeight;
    sidebar.scrollTop = 200;
    ownScrollTop = sidebar.scrollTop;
    sidebar.scrollTop = 0;
    filler.remove();
  }
  const out = {
    beforeScrollH,
    scrollY,
    ...initial,
    navLinks,
    bottomAfterSidebarScroll,
    connectionAfterSidebarScroll,
    ownScrollTop,
    ownScrollHeight,
    ownClientHeight,
  };
  window.scrollTo(0, 0);
  await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  return out;
})()"""


MOBILE_HEADER_SCROLL_PROBE = """(async () => {
  const info = (el) => {
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {
      display: cs.display,
      visibility: cs.visibility,
      opacity: parseFloat(cs.opacity),
      position: cs.position,
      rect: [r.left, r.top, r.right, r.bottom],
    };
  };
  window.scrollTo(0, 1200);
  await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  const out = {
    scrollY: window.scrollY,
    sidebar: info(document.querySelector(".sidebar")),
    nav: info(document.getElementById("navigation")),
    menuBtn: info(document.querySelector(".mobile-menu-btn")),
  };
  window.scrollTo(0, 0);
  await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  return out;
})()"""


async def test_dashboard_kit_pages_render_unclipped_past_720px_on_short_and_long_layouts(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import time

    from cc_unichat import pages
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log
    from cc_unichat.model import Event, State
    from cc_unichat.reduce import reduce
    from cc_unichat.spend import BUDGET, DEFAULT

    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE

    def full_box(dom: str) -> tuple[int, int]:
        m = (d := picture.DRAWN.search(dom)) and picture.SIZE.fullmatch(d[1])
        return (int(m[1]), int(m[2])) if m else (1280, 720)

    def build_server(events: list[tuple[str, str, dict[str, object]]], db_name: str) -> Daemon:
        state, at = State(), 1797030000.0
        for seq, (kind, subject, data) in enumerate(events, 1):
            state, _ = reduce(state, Event(seq, at, kind, subject, data))
        daemon = Daemon(Log(tmp_path / db_name), {})
        daemon.state = state
        return daemon

    short_dec = {
        "title": "Enable verbose logging on staging?",
        "blocks": [
            {"kind": "story", "happened": "Two retries failed without traces.", "matters": "Isolates the timeout."},
            {
                "kind": "options",
                "recommended": "Enable",
                "options": [{"label": "Enable", "detail": "Debug logs"}, {"label": "Keep off", "detail": "No change"}],
            },
        ],
    }
    (short_dir := tmp_path / "short").mkdir()
    short_png_path = await live.shot(short_dec, short_dir, "page-dec-3")
    short_img, p_sd = _png_decode(short_png_path.read_bytes()), probe.post[-1]
    assert short_img[0] == 1280 and 720 <= short_img[1] < 1200
    assert len(p_sd["stories"]) == 1
    _assert_visible_box(p_sd["stories"][0], short_img, min_ink=30)
    assert "Two retries failed without traces." in p_sd["stories"][0]["text"]
    assert "Isolates the timeout." in p_sd["stories"][0]["text"]
    assert p_sd["lastSection"] is not None and "Enable" in p_sd["lastSection"]["text"]
    _assert_visible_box(p_sd["lastSection"], short_img, min_ink=30)

    short_dec_daemon = build_server(
        [
            ("owner.said", "sim/1", {"text": "enable verbose logging?", "channel": "C1"}),
            ("judge.answered", "ask-1", {"question": "route", "lane": "lane-log", "channel": "C1"}),
            ("decide", "ask-1", {"doc": short_dec}),
        ],
        "short-dec-mob.db",
    )
    short_dec_url = f"{(await web.Web(short_dec_daemon).listen(0))[0]}#/page/page-dec-3"
    _, short_dec_mob_png = await picture.capture(
        short_dec_url, tmp_path / "dec-short-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    short_dm_img, p_sdm = _png_decode(short_dec_mob_png), probe.post[-1]
    assert short_dm_img[0] == 390 and 720 <= short_dm_img[1] < 1200
    assert len(p_sdm["stories"]) == 1
    _assert_visible_box(p_sdm["stories"][0], short_dm_img, min_ink=30)
    assert "Two retries failed without traces." in p_sdm["stories"][0]["text"]

    arch_doc = {
        "arch": 1,
        "name": "handover",
        "title": "Dual-write during handover",
        "nodes": [
            {"id": "api", "kind": "service", "name": "API", "role": "handles writes"},
            {
                "id": "old",
                "kind": "store",
                "medium": "disk",
                "name": "Old queue",
                "role": "retiring",
                "status": "retired",
            },
            {"id": "new", "kind": "store", "medium": "disk", "name": "New queue", "role": "target"},
        ],
        "edges": [{"from": "api", "to": "old", "label": "writes"}, {"from": "api", "to": "new", "label": "writes"}],
        "stories": [
            {
                "id": "dual",
                "label": "Dual-write window",
                "tone": "ok",
                "steps": [{"from": "api", "to": "new", "say": "Mirror every claim to new queue"}],
            }
        ],
    }
    long_dec = {
        "title": "How should claims move to the new queue during the handover?",
        "blocks": [
            {
                "kind": "story",
                "happened": "The new claims queue is built and green on staging.",
                "matters": "Handover opens Thursday; picking today unblocks both builders.",
                "rulings": ["no customer-visible downtime"],
            },
            {
                "kind": "table",
                "columns": ["Dimension", "Copy once", "Dual-write"],
                "rows": [[f"Metric {i}", f"Old {i}", f"New {i}"] for i in range(1, 10)],
            },
            {"kind": "visual", "visual": "arch", "caption": "Dual-write path", "source": json.dumps(arch_doc)},
            {"kind": "text", "text": "\n\n".join(f"Paragraph {i}: Parity check notes." for i in range(1, 24))},
            {
                "kind": "options",
                "recommended": "Dual-write",
                "options": [{"label": "Copy once", "cost": "4m downtime"}, {"label": "Dual-write", "cost": "2 days"}],
            },
        ],
    }
    (long_dir := tmp_path / "long").mkdir()
    probe.pre_js = DESKTOP_SIDEBAR_SCROLL_PROBE
    long_png_path = await live.shot(long_dec, long_dir, "page-dec-3")
    probe.pre_js = None

    sb = probe.pre[-1]
    assert sb["scrollY"] >= 1450, f"expected desktop scroll >= 1450px, got {sb}"
    for key in ("sidebar", "brand", "nav", "newAsk", "notifications"):
        el = sb[key]
        left, top, right, bottom = el["rect"]
        assert el["display"] != "none" and el["visibility"] == "visible" and el["opacity"] > 0, (key, el)
        assert 0 <= top and bottom <= 720 and 0 <= left and right <= 190 and right > left and bottom > top, (
            f"{key} lost from 1280x720 viewport after scrolling {sb['scrollY']}px: {el}"
        )
    for key in ("bottomAfterSidebarScroll", "connectionAfterSidebarScroll"):
        el = sb[key]
        left, top, right, bottom = el["rect"]
        assert 0 <= top and bottom <= 720 and 0 <= left and right <= 190 and right > left and bottom > top, (key, el)
    assert sb["navLinks"] and all(0 <= nl["rect"][1] and nl["rect"][3] <= 720 for nl in sb["navLinks"])
    assert sb["sidebar"]["position"] == "sticky" and sb["sidebar"]["overflowY"] in ("auto", "scroll")
    assert sb["ownScrollHeight"] > sb["ownClientHeight"] and sb["ownScrollTop"] > 0

    long_img, p_ld = _png_decode(long_png_path.read_bytes()), probe.post[-1]
    assert long_img[0] == 1280 and long_img[1] > 2200 and long_img[1] > short_img[1]
    assert len(p_ld["stories"]) == 1
    _assert_visible_box(p_ld["stories"][0], long_img, min_ink=40)
    assert "The new claims queue is built and green on staging." in p_ld["stories"][0]["text"]
    assert len(p_ld["arches"]) == 1 and p_ld["arches"][0]["archState"] == "ready"
    _assert_visible_box(p_ld["arches"][0], long_img, min_ink=50)
    last_ld = p_ld["lastSection"]
    assert last_ld is not None and "Dual-write" in last_ld["text"] and "Copy once" in last_ld["text"]
    last_ld_rect = _assert_visible_box(last_ld, long_img, min_ink=50)
    assert last_ld_rect[1] > 720 and last_ld_rect[0] >= 190
    assert last_ld_rect[3] <= p_ld["footer"]["rect"][1] + 2

    long_dec_daemon = build_server(
        [
            ("owner.said", "sim/1", {"text": "claims handover?", "channel": "C1"}),
            ("judge.answered", "ask-1", {"question": "route", "lane": "lane-claims", "channel": "C1"}),
            ("decide", "ask-1", {"doc": long_dec}),
        ],
        "long-dec-mob.db",
    )
    long_dec_url = f"{(await web.Web(long_dec_daemon).listen(0))[0]}#/page/page-dec-3"
    probe.pre_js = MOBILE_HEADER_SCROLL_PROBE
    _, long_dec_mob_png = await picture.capture(
        long_dec_url, tmp_path / "dec-long-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    probe.pre_js = None
    mob_sb = probe.pre[-1]
    assert mob_sb["scrollY"] >= 1000
    assert 0 <= mob_sb["sidebar"]["rect"][1] and mob_sb["sidebar"]["rect"][3] <= 65
    assert 0 <= mob_sb["nav"]["rect"][1] and mob_sb["nav"]["rect"][3] <= 65
    assert 0 <= mob_sb["menuBtn"]["rect"][1] and mob_sb["menuBtn"]["rect"][3] <= 65
    long_dm_img, p_ldm = _png_decode(long_dec_mob_png), probe.post[-1]
    assert long_dm_img[0] == 390 and long_dm_img[1] > 1800 and long_dm_img[1] > short_dm_img[1]
    assert len(p_ldm["stories"]) == 1
    _assert_visible_box(p_ldm["stories"][0], long_dm_img, min_ink=40)
    last_ldm_rect = _assert_visible_box(p_ldm["lastSection"], long_dm_img, min_ink=50)
    assert last_ldm_rect[1] > 720 and last_ldm_rect[3] <= p_ldm["footer"]["rect"][1] + 2
    assert "Dual-write" in p_ldm["lastSection"]["text"]

    async_applet = {
        "kind": "custom",
        "title": "Offscreen custom applet",
        "height": 80,
        "code": (
            "kit.live(async () => {"
            "  await new Promise((r) => setTimeout(r, 150));"
            "  kit.patch(document.getElementById('app'),"
            "    '<div style=\"height:180px;background:#be123c;color:#fff;padding:16px;"
            "font:600 18px sans-serif;border-radius:8px\">Offscreen applet rendered</div>');"
            "});"
        ),
    }
    failing_applet = {
        "kind": "custom",
        "title": "Failing custom applet",
        "height": 80,
        "code": "kit.live(() => { throw new Error('intentional mount failure'); });",
    }
    short_kit_doc = {
        "title": "Short custom kit page",
        "blocks": [{"kind": "text", "text": "Short note."}, async_applet],
    }
    long_kit_doc = {
        "title": "Long custom kit page",
        "blocks": [
            {"kind": "text", "text": "\n\n".join(f"Section {i}: Rollout notes." for i in range(1, 28))},
            async_applet,
            {"kind": "text", "text": "Final rollout sign-off section."},
        ],
    }
    pages.check(short_kit_doc)
    pages.check(long_kit_doc)
    kit_daemon = build_server(
        [
            ("budget.configured", BUDGET, dict(DEFAULT)),
            ("owner.said", "sim/1", {"text": "audit cost and rollout", "channel": "C1"}),
            ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            ("page", "ask-2", short_kit_doc),
            ("page", "ask-2", long_kit_doc),
            ("page", "ask-2", {"title": "Failed mount page", "blocks": [failing_applet]}),
        ],
        "kit.db",
    )
    base = (await web.Web(kit_daemon).listen(0))[0]
    swatch = (190, 18, 60)

    _, short_kit_png = await picture.capture(
        f"{base}#/page/page-4", tmp_path / "kit-short-desk", size=(1280, 720), wait=live.READY, clip=full_box
    )
    sk_img, p_sk = _png_decode(short_kit_png), probe.post[-1]
    assert sk_img[0] == 1280 and 720 <= sk_img[1] < 1000
    assert len(p_sk["frames"]) == 1 and p_sk["frames"][0]["kitState"] == "ready"
    _, sk_hits = _png_region_stats(sk_img, p_sk["frames"][0]["rect"], target_rgb=swatch)
    assert sk_hits > 5000

    _, short_mob_png = await picture.capture(
        f"{base}#/page/page-4", tmp_path / "kit-short-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    sm_img, p_sm = _png_decode(short_mob_png), probe.post[-1]
    assert sm_img[0] == 390 and 720 <= sm_img[1] < 1100
    assert len(p_sm["frames"]) == 1 and p_sm["frames"][0]["kitState"] == "ready"
    _, sm_hits = _png_region_stats(sm_img, p_sm["frames"][0]["rect"], target_rgb=swatch)
    assert sm_hits > 2000

    _, kit_png = await picture.capture(
        f"{base}#/page/page-5", tmp_path / "kit-desk", size=(1280, 720), wait=live.READY, clip=full_box
    )
    lk_img, p_lk = _png_decode(kit_png), probe.post[-1]
    assert lk_img[0] == 1280 and lk_img[1] > 1400 and lk_img[1] > sk_img[1]
    assert len(p_lk["frames"]) == 1 and p_lk["frames"][0]["kitState"] == "ready"
    lk_frect = p_lk["frames"][0]["rect"]
    assert lk_frect[1] > 720 and lk_frect[3] - lk_frect[1] >= 160 and lk_frect[0] >= 190
    assert lk_frect[3] <= p_lk["footer"]["rect"][1] + 2
    _, lk_hits = _png_region_stats(lk_img, lk_frect, target_rgb=swatch)
    assert lk_hits > 5000
    lk_last_rect = _assert_visible_box(p_lk["lastSection"], lk_img, min_ink=30)
    assert "Final rollout sign-off section." in p_lk["lastSection"]["text"]
    assert lk_last_rect[1] > lk_frect[1] and lk_last_rect[3] <= p_lk["footer"]["rect"][1] + 2

    _, mob_png = await picture.capture(
        f"{base}#/page/page-5", tmp_path / "kit-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    lm_img, p_lm = _png_decode(mob_png), probe.post[-1]
    assert lm_img[0] == 390 and lm_img[1] > 1400 and lm_img[1] > sm_img[1]
    assert len(p_lm["frames"]) == 1 and p_lm["frames"][0]["kitState"] == "ready"
    lm_frect = p_lm["frames"][0]["rect"]
    assert lm_frect[1] > 720 and lm_frect[3] - lm_frect[1] >= 160
    assert lm_frect[3] <= p_lm["footer"]["rect"][1] + 2
    _, lm_hits = _png_region_stats(lm_img, lm_frect, target_rgb=swatch)
    assert lm_hits > 2000
    lm_last_rect = _assert_visible_box(p_lm["lastSection"], lm_img, min_ink=30)
    assert "Final rollout sign-off section." in p_lm["lastSection"]["text"]
    assert lm_last_rect[1] > lm_frect[1] and lm_last_rect[3] <= p_lm["footer"]["rect"][1] + 2

    t0 = time.monotonic()
    empty_and_failed_wait = (
        "(async () => {"
        "  const empty = document.createElement('cc-page');"
        "  empty.doc = null;"
        "  const unmounted = document.createElement('cc-page');"
        "  document.body.append(empty, unmounted);"
        "  await window.__ccuReady();"
        "})()"
    )
    _, fail_png = await picture.capture(
        f"{base}#/page/page-6", tmp_path / "kit-failed", size=(1280, 720), wait=empty_and_failed_wait, clip=full_box
    )
    assert time.monotonic() - t0 < 15
    assert _png_decode(fail_png)[0] == 1280
    p_fail = probe.post[-1]
    assert "empty" in p_fail["ccStates"] and None in p_fail["ccStates"]
    assert len(p_fail["frames"]) == 1 and p_fail["frames"][0]["kitState"] == "failed"
