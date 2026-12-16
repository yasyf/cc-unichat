from __future__ import annotations

import asyncio
import base64
import json
import os
import re
import struct
import subprocess
import sys
import time
import unicodedata
import zlib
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


_TEXT_PROBE_HELPERS = """
  const chainCheck = (el) => {
    let cur = el, hidden = null;
    const clips = [];
    while (cur && cur.nodeType === 1) {
      const cs = getComputedStyle(cur);
      if (cs.display === "none") hidden ||= `display:none on ${cur.tagName}`;
      if (cs.visibility !== "visible") hidden ||= `visibility:${cs.visibility} on ${cur.tagName}`;
      if (parseFloat(cs.opacity) <= 0) hidden ||= `opacity:${cs.opacity} on ${cur.tagName}`;
      if (cs.clipPath && cs.clipPath !== "none") hidden ||= `clip-path:${cs.clipPath} on ${cur.tagName}`;
      if (cs.clip && cs.clip !== "auto") hidden ||= `clip:${cs.clip} on ${cur.tagName}`;
      const clipX = ["hidden", "clip", "scroll", "auto"].includes(cs.overflowX);
      const clipY = ["hidden", "clip", "scroll", "auto"].includes(cs.overflowY);
      if ((clipX || clipY) && cur !== document.documentElement && cur !== document.body) {
        const r = cur.getBoundingClientRect(), svg = cur instanceof SVGElement;
        const l = svg ? r.left : r.left + cur.clientLeft, t = svg ? r.top : r.top + cur.clientTop;
        const w = svg ? r.width : cur.clientWidth, h = svg ? r.height : cur.clientHeight;
        clips.push({
          tag: cur.tagName, cls: typeof cur.className === "string" ? cur.className : "",
          clipX, clipY, rect: [l, t, l + w, t + h],
          scrollOverflowX: !svg && clipX && cur.scrollWidth > cur.clientWidth + 2,
          scrollOverflowY: !svg && clipY && cur.scrollHeight > cur.clientHeight + 2,
        });
      }
      const root = cur.getRootNode();
      cur = cur.parentElement || (root instanceof ShadowRoot ? root.host : null);
    }
    return { hidden, clips };
  };
  const textRuns = (el, exclude = null) => {
    const out = [], walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    for (let node; (node = walker.nextNode()); ) {
      const raw = node.nodeValue || "", trimmed = raw.trim(), parent = node.parentElement;
      if (!trimmed || !parent || (exclude && parent.closest(exclude))) continue;
      const range = document.createRange();
      range.setStart(node, raw.search(/\\S/));
      range.setEnd(node, raw.search(/\\S\\s*$/) + 1);
      const rects = [...range.getClientRects()].map((r) => [r.left, r.top, r.right, r.bottom]);
      out.push({ text: trimmed, rects, ...chainCheck(parent) });
    }
    return out;
  };
  const svgTextRuns = (root) => [...root.querySelectorAll("svg text")]
    .filter((t) => !t.closest("defs") && (t.textContent || "").trim())
    .map((t) => {
      const r = t.getBoundingClientRect();
      return { text: t.textContent.trim(), rects: [[r.left, r.top, r.right, r.bottom]], ...chainCheck(t) };
    });
  const boxInfo = (el) => {
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {
      cls: typeof el.className === "string" ? el.className : "", story: el.dataset?.story ?? null,
      display: cs.display, visibility: cs.visibility, opacity: parseFloat(cs.opacity),
      rect: [r.left, r.top, r.right, r.bottom], text: (el.innerText || "").trim(), ...chainCheck(el),
    };
  };
"""

_MEASURE_PNG_JS = """(async (b64, regions) => {
  const img = new Image();
  img.src = "data:image/png;base64," + b64;
  await img.decode();
  const canvas = document.createElement("canvas");
  canvas.width = img.naturalWidth;
  canvas.height = img.naturalHeight;
  const ctx = canvas.getContext("2d", { willReadFrequently: true });
  ctx.drawImage(img, 0, 0);
  const scale = window.devicePixelRatio || 1;
  const stats = regions.map(({ rect, pad = 0, swatch = null, tol = 16 }) => {
    const [l, t, r, b] = rect;
    const oob = l < -1 || t < -1 || r * scale > canvas.width + 2 || b * scale > canvas.height + 2;
    const x0 = Math.max(0, Math.floor((l - pad) * scale)), y0 = Math.max(0, Math.floor((t - pad) * scale));
    const x1 = Math.min(canvas.width, Math.ceil((r + pad) * scale));
    const y1 = Math.min(canvas.height, Math.ceil((b + pad) * scale));
    if (x1 <= x0 || y1 <= y0) return { rect, oob, w: 0, h: 0, ink: 0, hits: 0 };
    const w = x1 - x0, h = y1 - y0, data = ctx.getImageData(x0, y0, w, h).data;
    const counts = new Map();
    let modeKey = 0, modeCount = 0;
    for (let i = 0; i < data.length; i += 4) {
      const key = (data[i] << 16) | (data[i + 1] << 8) | data[i + 2];
      const n = (counts.get(key) || 0) + 1;
      counts.set(key, n);
      if (n > modeCount) { modeCount = n; modeKey = key; }
    }
    const bgR = (modeKey >> 16) & 255, bgG = (modeKey >> 8) & 255, bgB = modeKey & 255;
    let ink = 0, hits = 0;
    for (let i = 0; i < data.length; i += 4) {
      const r0 = data[i], g0 = data[i + 1], b0 = data[i + 2];
      if (Math.max(Math.abs(r0 - bgR), Math.abs(g0 - bgG), Math.abs(b0 - bgB)) >= 25) ink += 1;
      if (swatch && Math.max(Math.abs(r0 - swatch[0]), Math.abs(g0 - swatch[1]), Math.abs(b0 - swatch[2])) <= tol) {
        hits += 1;
      }
    }
    return { rect, oob, w, h, ink, hits };
  });
  return { imgSize: [canvas.width, canvas.height], scale, stats };
})"""


def _collect_region_specs(
    node: object,
    specs: list[dict[str, object]],
    targets: list[tuple[list[object] | dict[str, object], int | str]],
    swatch: tuple[int, int, int] | None,
) -> None:
    if isinstance(node, dict):
        if isinstance(rects := node.get("rects"), list):
            for idx, rect in enumerate(rects):
                specs.append({"rect": rect})
                targets.append((rects, idx))
        if node.get("_measureBox") and "rect" in node:
            spec: dict[str, object] = {"rect": node["rect"], "pad": node.get("_pad", 0)}
            if node.get("_swatch") and swatch is not None:
                spec["swatch"] = list(swatch)
            specs.append(spec)
            targets.append((node, "pixels"))
        for key, value in node.items():
            if key not in ("rects", "rect"):
                _collect_region_specs(value, specs, targets, swatch)
    elif isinstance(node, list):
        for item in node:
            _collect_region_specs(item, specs, targets, swatch)


class _ChromeProbe:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.init_js: str | None = None
        self.pre_js: str | None = None
        self.post_js: str | None = None
        self.swatch: tuple[int, int, int] | None = None
        self.cpu_throttle: int = 1
        self.media: str | None = None
        self.print_pdf: bool = False
        self.pre: list[dict[str, object]] = []
        self.post: list[dict[str, object]] = []
        self.resizes: list[int] = []
        self.pdfs: list[bytes] = []
        self._last_width: int = 1280
        self._busy = False
        real_eval, real_call = picture.DevTools.evaluate, picture.DevTools.call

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
            if not self._busy and method == "Emulation.setDeviceMetricsOverride" and params:
                if "height" in params:
                    self.resizes.append(int(params["height"]))  # type: ignore[arg-type]
                if "width" in params:
                    self._last_width = int(params["width"])  # type: ignore[arg-type]
            if not self._busy and method == "Page.navigate":
                self._busy = True
                try:
                    if self.init_js:
                        await real_call(dt, "Page.addScriptToEvaluateOnNewDocument", {"source": self.init_js}, session)
                    if self.cpu_throttle > 1:
                        await real_call(dt, "Emulation.setCPUThrottlingRate", {"rate": self.cpu_throttle}, session)
                    if self.media:
                        await real_call(dt, "Emulation.setEmulatedMedia", {"media": self.media}, session)
                finally:
                    self._busy = False
            if (self.post_js or self.print_pdf) and not self._busy and method == "Page.captureScreenshot":
                self._busy = True
                try:
                    probed = await real_eval(dt, self.post_js, session) if self.post_js else None
                    shot = await real_call(dt, method, params, session)
                    if probed is not None:
                        specs: list[dict[str, object]] = []
                        targets: list[tuple[list[object] | dict[str, object], int | str]] = []
                        _collect_region_specs(probed, specs, targets, self.swatch)
                        expr = f"{_MEASURE_PNG_JS}({json.dumps(shot['data'])}, {json.dumps(specs)})"
                        measured = await real_eval(dt, expr, session)
                        for (container, key), stat in zip(targets, measured["stats"], strict=True):
                            container[key] = stat  # type: ignore[index]
                        probed |= {"imgSize": measured["imgSize"], "scale": measured["scale"]}
                        self.post.append(probed)
                    if self.print_pdf:
                        pdf_res = await real_call(
                            dt,
                            "Page.printToPDF",
                            {
                                "paperWidth": self._last_width / 96.0,
                                "paperHeight": 11.0,
                                "marginTop": 0.4,
                                "marginBottom": 0.4,
                                "marginLeft": 0.2,
                                "marginRight": 0.2,
                                "printBackground": True,
                            },
                            session,
                        )
                        self.pdfs.append(base64.b64decode(pdf_res["data"]))
                    return shot
                finally:
                    self._busy = False
            return await real_call(dt, method, params, session)

        monkeypatch.setattr(picture.DevTools, "evaluate", wrapped_eval)
        monkeypatch.setattr(picture.DevTools, "call", wrapped_call)


ARCH_STORY_PROBE = f"""(() => {{{_TEXT_PROBE_HELPERS}
  const ro = document.querySelector(".smap-readout");
  const withRuns = (el) => ({{ ...boxInfo(el), runs: textRuns(el, ".smap-hint, .n") }});
  const dotInfo = (d) => ({{ ...boxInfo(d), _measureBox: true, _pad: 2 }});
  return {{
    readout: ro ? withRuns(ro) : null,
    storylines: [...document.querySelectorAll(".smap-storyline")].map(withRuns),
    pathlines: [...document.querySelectorAll(".smap-pathline")].map(withRuns),
    dots: [...document.querySelectorAll(".smap-story-dot")].map(dotInfo),
    marks: [...document.querySelectorAll(".smap-readout li.risk, .smap-readout li.stop")].map(withRuns),
  }};
}})()"""

DASHBOARD_POST_PROBE = f"""(() => {{{_TEXT_PROBE_HELPERS}
  const withRuns = (el) => ({{ ...boxInfo(el), runs: textRuns(el, ".smap-hint, .n") }});
  const screen = document.getElementById("screen"), footer = document.querySelector(".workspace-footer");
  const sidebar = document.querySelector(".sidebar"), skipLink = document.querySelector(".skip-link");
  const band = document.getElementById("attention-band"), mainEl = document.getElementById("main");
  const ccPages = [...document.querySelectorAll("cc-page")];
  const storyPs = [], frames = [], arches = [], visuals = [], captions = [], sections = [];
  for (const cp of ccPages) {{
    if (!cp.shadowRoot) continue;
    for (const p of cp.shadowRoot.querySelectorAll(".cc-story-beat p")) {{
      storyPs.push({{ ...boxInfo(p), runs: textRuns(p) }});
    }}
    for (const f of cp.shadowRoot.querySelectorAll("iframe[data-cc-frame]")) {{
      frames.push({{
        ...boxInfo(f), kitState: f.dataset.kitState ?? null, kitError: f.dataset.kitError ?? null,
        _measureBox: true, _swatch: true,
      }});
    }}
    for (const a of cp.shadowRoot.querySelectorAll("[data-cc-arch-key]")) {{
      const canvas = a.querySelector(".smap-canvas"), smap = a.querySelector(".smap");
      arches.push({{
        ...boxInfo(a),
        archState: a.dataset.archState ?? null,
        smapClass: smap ? smap.className : null,
        canvasHeight: canvas ? Math.round(canvas.getBoundingClientRect().height) : 0,
        runs: svgTextRuns(a),
        storylines: [...a.querySelectorAll(".smap-storyline")].map(withRuns),
        _measureBox: true,
      }});
    }}
    for (const v of cp.shadowRoot.querySelectorAll("[data-cc-visual-key]")) {{
      const notice = v.querySelector(".cc-visual-failed"), svg = v.querySelector("svg");
      const foRuns = [...v.querySelectorAll("svg foreignObject")].flatMap((fo) => textRuns(fo));
      visuals.push({{
        ...boxInfo(v),
        kind: v.dataset.ccVisual ?? null,
        visualState: v.dataset.ccVisualState ?? null,
        hasHosted: Boolean(v.querySelector(".cc-hosted-visual")),
        hasSvg: Boolean(svg),
        hasCode: Boolean(v.querySelector(".cc-code-wrap")),
        hasFailed: Boolean(notice),
        runs: notice ? textRuns(notice) : [...foRuns, ...svgTextRuns(v)],
        _measureBox: true,
      }});
    }}
    for (const c of cp.shadowRoot.querySelectorAll(".cc-visual figcaption")) {{
      captions.push({{ ...boxInfo(c), runs: textRuns(c) }});
    }}
    for (const b of cp.shadowRoot.querySelectorAll(".cc-block")) {{
      if (b.classList.contains("cc-hosted-card")) continue;
      const d = boxInfo(b);
      if (d.rect[3] - d.rect[1] > 0) sections.push({{ ...d, runs: textRuns(b) }});
    }}
  }}
  const actions = screen?.querySelector(".decision-actions");
  if (actions) sections.push({{ ...boxInfo(actions), runs: textRuns(actions) }});
  sections.sort((a, b) => a.rect[3] - b.rect[3]);
  const mainBox = mainEl ? mainEl.getBoundingClientRect() : null;
  return {{
    viewport: [window.innerWidth, window.innerHeight],
    scrollWidth: document.documentElement.scrollWidth,
    scrollHeight: document.documentElement.scrollHeight,
    sidebar: sidebar ? boxInfo(sidebar) : null,
    skipLink: skipLink ? boxInfo(skipLink) : null,
    attentionBand: band ? boxInfo(band) : null,
    mainRect: mainBox ? [mainBox.left, mainBox.top, mainBox.right, mainBox.bottom, mainBox.width] : null,
    footer: footer ? boxInfo(footer) : null,
    ccStates: ccPages.map((p) => p.dataset.ccState ?? null), archDelay: window.__archDelay ?? null,
    storyPs, frames, arches, visuals, captions, lastSection: sections.length ? sections[sections.length - 1] : null,
  }};
}})()"""


def _scroll_probe(scroll_y: int, body: str) -> str:
    return f"""(async () => {{
  const info = (el) => {{
    const r = el.getBoundingClientRect(), cs = getComputedStyle(el);
    return {{
      display: cs.display, visibility: cs.visibility, opacity: parseFloat(cs.opacity),
      position: cs.position, overflowY: cs.overflowY, rect: [r.left, r.top, r.right, r.bottom],
    }};
  }};
  const raf2 = () => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
  window.scrollTo(0, {scroll_y});
  await raf2();
  const sidebar = document.querySelector(".sidebar");
  const out = {{ scrollY: window.scrollY, sidebar: info(sidebar), nav: info(document.getElementById("navigation")) }};
  {body}
  window.scrollTo(0, 0);
  await raf2();
  return out;
}})()"""


DESKTOP_SIDEBAR_SCROLL_PROBE = _scroll_probe(
    1500,
    """
  Object.assign(out, {
    brand: info(document.querySelector(".brand")),
    newAsk: info(document.querySelector(".new-ask")),
    notifications: info(document.getElementById("notifications")),
    navLinks: [...document.querySelectorAll("#navigation .nav-link")].map(info),
  });
  sidebar.scrollTop = sidebar.scrollHeight;
  out.bottomAfterSidebarScroll = info(document.querySelector(".sidebar-bottom"));
  out.connectionAfterSidebarScroll = info(document.getElementById("connection"));
  sidebar.scrollTop = 0;
  let ownScrollTop = 0, ownScrollHeight = sidebar.scrollHeight;
  const cols = document.getElementById("collections");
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
  Object.assign(out, { ownScrollTop, ownScrollHeight, ownClientHeight: sidebar.clientHeight });
""",
)

MOBILE_HEADER_SCROLL_PROBE = _scroll_probe(1200, 'out.menuBtn = info(document.querySelector(".mobile-menu-btn"));')

DELAYED_ARCH_INIT_JS = """(() => {
  const state = (window.__archDelay = {
    intercepted: 0,
    sawLoadingAfterFonts: false,
    fontsStatusAtLoading: null,
    fontsReadyAt: 0,
    released: false,
    releasedAt: 0,
    readyAt: 0,
  });
  let delayedLink = null;
  const attachGate = () => {
    if (delayedLink || !document.head) return;
    delayedLink = document.createElement("link");
    delayedLink.rel = "ccu-delayed-arch";
    delayedLink.setAttribute("href", "https://example.invalid/?family=Shantell+Sans");
    document.head.appendChild(delayedLink);
    state.intercepted += 1;
  };
  document.addEventListener("DOMContentLoaded", attachGate, { once: true });
  let scheduled = false;
  const poll = () => {
    attachGate();
    for (const cp of document.querySelectorAll("cc-page")) {
      const arch = cp.shadowRoot?.querySelector("[data-cc-arch-key]");
      if (arch?.dataset.archState === "loading" && delayedLink && !scheduled) {
        scheduled = true;
        document.fonts.ready.then(() => {
          state.fontsReadyAt = performance.now();
          state.fontsStatusAtLoading = document.fonts.status;
          if (arch.dataset.archState === "loading") state.sawLoadingAfterFonts = true;
          setTimeout(() => {
            state.released = true;
            state.releasedAt = performance.now();
            delayedLink.dispatchEvent(new Event("error"));
          }, 450);
        });
      }
      if (arch?.dataset.archState === "ready") {
        state.readyAt = performance.now();
        return;
      }
    }
    requestAnimationFrame(poll);
  };
  requestAnimationFrame(poll);
})();"""

ARCH_READY_SNAPSHOT_PROBE = """(() => {
  const archStates = [];
  for (const cp of document.querySelectorAll("cc-page")) {
    if (!cp.shadowRoot) continue;
    for (const a of cp.shadowRoot.querySelectorAll("[data-cc-arch-key]")) {
      archStates.push(a.dataset.archState ?? null);
    }
  }
  return {
    resolvedAt: performance.now(),
    released: Boolean(window.__archDelay?.released),
    fontsStatus: document.fonts.status,
    archStates,
  };
})()"""


def _assert_text_visible(
    item: dict[str, object],
    *,
    expected: tuple[str, ...] = (),
    min_ink: int = 8,
    min_top: float | None = None,
    min_left: float | None = None,
    max_bottom: float | None = None,
) -> list[float]:
    assert item["hidden"] is None, f"hidden element: {item}"
    runs = item["runs"]
    assert isinstance(runs, list) and runs, f"no text runs in {item}"
    joined = " ".join(str(r["text"]) for r in runs)
    for needle in expected:
        assert needle in joined, f"missing {needle!r} in visible text runs {joined!r}"
    bounds = [float("inf"), float("inf"), float("-inf"), float("-inf")]
    for run in runs:
        text = str(run["text"])
        assert run["hidden"] is None, f"hidden text {text!r}: {run['hidden']}"
        clips = run["clips"]
        for clip in clips:
            assert not clip["scrollOverflowX"], f"horizontal scroll clip on {clip} for {text!r}"
            assert not clip["scrollOverflowY"], f"vertical scroll clip on {clip} for {text!r}"
        rects = run["rects"]
        assert rects, f"no client rects for text {text!r}"
        need = min_ink if len(text) >= 4 else 1
        for stat in rects:
            left, top, right, bottom = [float(v) for v in stat["rect"]]
            assert right > left and bottom > top and stat["w"] > 0 and stat["h"] > 0, (
                f"empty text rect {stat} for {text!r}"
            )
            assert not stat["oob"], f"text rect outside capture bounds: {stat} for {text!r}"
            for clip in clips:
                cl, ct, cr, cb = [float(v) for v in clip["rect"]]
                if clip["clipX"]:
                    assert left >= cl - 1.5 and right <= cr + 1.5, (
                        f"horizontally clipped {stat['rect']} by {clip} for {text!r}"
                    )
                if clip["clipY"]:
                    assert top >= ct - 1.5 and bottom <= cb + 1.5, (
                        f"vertically clipped {stat['rect']} by {clip} for {text!r}"
                    )
            assert stat["ink"] >= need, f"expected painted ink >= {need} in text rect {stat} for {text!r}"
            if min_top is not None:
                assert top >= min_top, f"expected text top >= {min_top}, got {top} for {text!r}"
            if min_left is not None:
                assert left >= min_left, f"expected text left >= {min_left}, got {left} for {text!r}"
            if max_bottom is not None:
                assert bottom <= max_bottom, f"expected text bottom <= {max_bottom}, got {bottom} for {text!r}"
            bounds = [min(bounds[0], left), min(bounds[1], top), max(bounds[2], right), max(bounds[3], bottom)]
    return bounds


def _full_box(dom: str) -> tuple[int, int]:
    m = (d := picture.DRAWN.search(dom)) and picture.SIZE.fullmatch(d[1])
    return (int(m[1]), int(m[2])) if m else (1280, 720)


async def _serve_events(tmp_path: Path, events: list[tuple[str, str, dict[str, object]]], db_name: str) -> str:
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log
    from cc_unichat.model import Event, State
    from cc_unichat.reduce import reduce

    state, at = State(), 1797030000.0
    for seq, (kind, subject, data) in enumerate(events, 1):
        state, _ = reduce(state, Event(seq, at, kind, subject, data))
    daemon = Daemon(Log(tmp_path / db_name), {})
    daemon.state = state
    return (await web.Web(daemon).listen(0))[0]


async def _serve_decision(tmp_path: Path, doc: dict[str, object], lane: str, db_name: str) -> str:
    return await _serve_events(
        tmp_path,
        [
            ("owner.said", "sim/1", {"text": doc["title"], "channel": "C1"}),
            ("judge.answered", "ask-1", {"question": "route", "lane": lane, "channel": "C1"}),
            ("decide", "ask-1", {"doc": doc}),
        ],
        db_name,
    )


async def _serve_kit(tmp_path: Path, db_name: str, *, check_docs: bool = False) -> str:
    from cc_unichat import pages
    from cc_unichat.spend import BUDGET, DEFAULT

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
    short_kit = {"title": "Short custom kit page", "blocks": [{"kind": "text", "text": "Short note."}, async_applet]}
    long_kit = {
        "title": "Long custom kit page",
        "blocks": [
            {"kind": "text", "text": "\n\n".join(f"Section {i}: Rollout notes." for i in range(1, 28))},
            async_applet,
            {"kind": "text", "text": "Final rollout sign-off section."},
        ],
    }
    short_cost_kit = {
        "title": "Short cost kit page",
        "blocks": [{"kind": "text", "text": "Short note."}, {"kind": "cost"}],
    }
    long_cost_kit = {
        "title": "Long cost kit page",
        "blocks": [
            {"kind": "text", "text": "\n\n".join(f"Section {i}: Rollout notes." for i in range(1, 18))},
            {"kind": "cost"},
        ],
    }
    if check_docs:
        pages.check(short_kit)
        pages.check(long_kit)
        pages.check(short_cost_kit)
        pages.check(long_cost_kit)
    return await _serve_events(
        tmp_path,
        [
            ("budget.configured", BUDGET, dict(DEFAULT)),
            ("owner.said", "sim/1", {"text": "audit cost and rollout", "channel": "C1"}),
            ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            ("page", "ask-2", short_kit),
            ("page", "ask-2", long_kit),
            ("page", "ask-2", {"title": "Failed mount page", "blocks": [failing_applet]}),
            ("page", "ask-2", short_cost_kit),
            ("page", "ask-2", long_cost_kit),
        ],
        db_name,
    )


def _handover_arch() -> dict[str, object]:
    return {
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


def _short_decision() -> dict[str, object]:
    return {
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


def _long_decision() -> dict[str, object]:
    return {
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
            {"kind": "visual", "visual": "arch", "caption": "Dual-write path", "source": json.dumps(_handover_arch())},
            {"kind": "text", "text": "\n\n".join(f"Paragraph {i}: Parity check notes." for i in range(1, 24))},
            {
                "kind": "options",
                "recommended": "Dual-write",
                "options": [{"label": "Copy once", "cost": "4m downtime"}, {"label": "Dual-write", "cost": "2 days"}],
            },
        ],
    }


def _assert_story_paragraphs(probed: dict[str, object], expected_beats: tuple[str, str]) -> None:
    story_ps = probed["storyPs"]
    assert isinstance(story_ps, list) and len(story_ps) == len(expected_beats), (
        f"unexpected story <p> count: {story_ps}"
    )
    for p_item, expected_text in zip(story_ps, expected_beats, strict=True):
        _assert_text_visible(p_item, expected=(expected_text,), min_ink=10)


def _assert_visual_captions(
    probed: dict[str, object],
    expected: tuple[str, ...],
    *,
    min_ink: int = 8,
    min_left: float | None = None,
    max_bottom: float | None = None,
) -> None:
    captions = probed["captions"]
    assert isinstance(captions, list) and len(captions) == len(expected), (
        f"unexpected visual <figcaption> count: {captions}"
    )
    for caption, expected_text in zip(captions, expected, strict=True):
        _assert_text_visible(
            caption, expected=(expected_text,), min_ink=min_ink, min_left=min_left, max_bottom=max_bottom
        )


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
    p0 = probe.post[-1]
    _assert_text_visible(
        p0["readout"],
        expected=("As placed", "Write reaches logical db writer", "If orders moves later", "Two-writer commit is open"),
        min_ink=12,
    )
    by_id0 = {s["story"]: s for s in p0["storylines"]}
    assert set(by_id0) == {"placed", "moved"}
    _assert_text_visible(by_id0["placed"], expected=("Write reaches logical db writer",), min_ink=12)
    _assert_text_visible(by_id0["moved"], expected=("Two-writer commit is open",), min_ink=12)
    assert {"smap-story-dot ok", "smap-story-dot pending"} <= {d["cls"] for d in p0["dots"]}
    for d in p0["dots"]:
        assert d["hidden"] is None and not d["pixels"]["oob"] and d["pixels"]["ink"] >= 1
    assert any(m["cls"] == "risk" and "Two-writer commit is open" in m["text"] for m in p0["marks"])
    _assert_text_visible(p0["marks"][0], expected=("Two-writer commit is open",), min_ink=12)

    out_start = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed"}}), pics)
    assert out_start.is_file() and png_box(out_start) == drawn_box(drawn[1])
    p1 = probe.post[-1]
    _assert_text_visible(
        p1["readout"], expected=("Write reaches logical db writer", "Two-writer commit is open"), min_ink=12
    )
    assert p1["readout"]["text"].count("Write reaches logical db writer") == 1
    by_id1 = {s["story"]: s for s in p1["storylines"]}
    assert "placed" not in by_id1 and "moved" in by_id1
    _assert_text_visible(by_id1["moved"], expected=("Two-writer commit is open",), min_ink=12)

    with_path = base | {
        "path": {"title": "Normal write", "steps": [{"from": "caller", "to": "w1", "say": "Send write"}]}
    }
    out_both = await picture.draw("arch", json.dumps(with_path), pics)
    assert out_both.is_file() and png_box(out_both) == drawn_box(drawn[2])
    p2 = probe.post[-1]
    assert len(p2["pathlines"]) == 1
    _assert_text_visible(p2["pathlines"][0], expected=("Normal write", "Send write"), min_ink=12)
    by_id2 = {s["story"]: s for s in p2["storylines"]}
    assert set(by_id2) == {"placed", "moved"}
    for st in by_id2.values():
        _assert_text_visible(st, min_ink=12)

    out_node = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed", "node": "w1"}}), pics)
    assert out_node.is_file() and png_box(out_node) == drawn_box(drawn[3])
    p3 = probe.post[-1]
    _assert_text_visible(p3["readout"], expected=("Writer", "Write reaches logical db writer"), min_ink=12)
    assert p3["readout"]["text"].count("Write reaches logical db writer") == 1
    by_id3 = {s["story"]: s for s in p3["storylines"]}
    assert set(by_id3) == {"placed", "moved"}
    for st in by_id3.values():
        _assert_text_visible(st, min_ink=12)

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
    p4 = probe.post[-1]
    _assert_text_visible(
        p4["readout"], expected=("Happy path", "Accept request", "Retry path", "Abort batch"), min_ink=12, min_top=720
    )
    by_id4 = {s["story"]: s for s in p4["storylines"]}
    assert set(by_id4) == {"happy", "retry"}
    for st in by_id4.values():
        _assert_text_visible(st, min_ink=12, min_top=720)
    assert any(m["cls"] == "stop" and "Abort batch" in m["text"] for m in p4["marks"])
    _assert_text_visible(p4["marks"][0], expected=("Abort batch",), min_ink=12, min_top=720)


async def test_dashboard_decision_pages_render_unclipped_story_text_and_sticky_nav(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
    short_dec, long_dec = _short_decision(), _long_decision()
    short_beats = ("Two retries failed without traces.", "Isolates the timeout.")
    long_beats = (
        "The new claims queue is built and green on staging.",
        "Handover opens Thursday; picking today unblocks both builders.",
    )
    long_captions = ("Dual-write path",)

    (short_dir := tmp_path / "short").mkdir()
    await live.shot(short_dec, short_dir, "page-dec-3")
    p_sd = probe.post[-1]
    assert p_sd["imgSize"][0] == 1280 and 720 <= p_sd["imgSize"][1] < 1200
    _assert_story_paragraphs(p_sd, short_beats)
    _assert_text_visible(p_sd["lastSection"], expected=("Enable",), min_ink=8)

    short_base = await _serve_decision(tmp_path, short_dec, "lane-log", "short-dec-mob.db")
    await picture.capture(
        f"{short_base}#/page/page-dec-3", tmp_path / "dec-short-mob", size=(390, 720), wait=live.READY, clip=_full_box
    )
    p_sdm = probe.post[-1]
    assert p_sdm["imgSize"][0] == 390 and 720 <= p_sdm["imgSize"][1] < 1200
    _assert_story_paragraphs(p_sdm, short_beats)
    _assert_text_visible(p_sdm["lastSection"], expected=("Enable",), min_ink=8)

    (long_dir := tmp_path / "long").mkdir()
    probe.pre_js = DESKTOP_SIDEBAR_SCROLL_PROBE
    await live.shot(long_dec, long_dir, "page-dec-3")
    probe.pre_js = None
    sb = probe.pre[-1]
    assert sb["scrollY"] >= 1450, f"expected desktop scroll >= 1450px, got {sb}"
    for key in (
        "sidebar",
        "brand",
        "nav",
        "newAsk",
        "notifications",
        "bottomAfterSidebarScroll",
        "connectionAfterSidebarScroll",
    ):
        el = sb[key]
        left, top, right, bottom = el["rect"]
        assert el["display"] != "none" and el["visibility"] == "visible" and el["opacity"] > 0, (key, el)
        assert 0 <= top and bottom <= 720 and 0 <= left and right <= 190 and right > left and bottom > top, (
            f"{key} lost from 1280x720 viewport after scrolling {sb['scrollY']}px: {el}"
        )
    assert sb["navLinks"] and all(0 <= nl["rect"][1] and nl["rect"][3] <= 720 for nl in sb["navLinks"])
    assert sb["sidebar"]["position"] == "sticky" and sb["sidebar"]["overflowY"] in ("auto", "scroll")
    assert sb["ownScrollHeight"] > sb["ownClientHeight"] and sb["ownScrollTop"] > 0

    p_ld = probe.post[-1]
    assert p_ld["imgSize"][0] == 1280 and p_ld["imgSize"][1] > 2200 and p_ld["imgSize"][1] > p_sd["imgSize"][1]
    _assert_story_paragraphs(p_ld, long_beats)
    assert len(p_ld["arches"]) == 1 and p_ld["arches"][0]["archState"] == "ready"
    _assert_text_visible(p_ld["arches"][0], expected=("API", "Old queue", "New queue"), min_ink=8)
    _assert_visual_captions(p_ld, long_captions, min_left=190, max_bottom=p_ld["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_ld["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        min_left=190,
        max_bottom=p_ld["footer"]["rect"][1] + 2,
    )

    long_base = await _serve_decision(tmp_path, long_dec, "lane-claims", "long-dec-mob.db")
    probe.pre_js = MOBILE_HEADER_SCROLL_PROBE
    await picture.capture(
        f"{long_base}#/page/page-dec-3", tmp_path / "dec-long-mob", size=(390, 720), wait=live.READY, clip=_full_box
    )
    probe.pre_js = None
    mob_sb = probe.pre[-1]
    assert mob_sb["scrollY"] >= 1000
    for key in ("sidebar", "nav", "menuBtn"):
        assert 0 <= mob_sb[key]["rect"][1] and mob_sb[key]["rect"][3] <= 65, (key, mob_sb[key])
    p_ldm = probe.post[-1]
    assert p_ldm["imgSize"][0] == 390 and p_ldm["imgSize"][1] > 1800 and p_ldm["imgSize"][1] > p_sdm["imgSize"][1]
    _assert_story_paragraphs(p_ldm, long_beats)
    _assert_visual_captions(p_ldm, long_captions, max_bottom=p_ldm["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_ldm["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        max_bottom=p_ldm["footer"]["rect"][1] + 2,
    )

    print_wait = (
        "(async () => {"
        " document.documentElement.setAttribute('data-print', '');"
        " await new Promise((r) => requestAnimationFrame(r));"
        " await window.__ccuReady();"
        "})()"
    )
    for tag, size, min_left in (("desk", (1280, 720), 190), ("mob", (390, 720), None)):
        await picture.capture(
            f"{long_base}#/page/page-dec-3",
            tmp_path / f"dec-long-print-{tag}",
            size=size,
            wait=print_wait,
            clip=_full_box,
        )
        p_pr = probe.post[-1]
        assert p_pr["imgSize"][0] == size[0]
        assert len(p_pr["arches"]) == 1 and p_pr["arches"][0]["archState"] == "ready"
        arch = p_pr["arches"][0]
        _assert_text_visible(arch, expected=("API", "Old queue", "New queue"), min_ink=8, min_left=min_left)
        _assert_visual_captions(p_pr, long_captions, min_left=min_left, max_bottom=p_pr["footer"]["rect"][1] + 2)
        by_id = {s["story"]: s for s in arch["storylines"]}
        assert set(by_id) == {"dual"}
        _assert_text_visible(
            by_id["dual"],
            expected=("Dual-write window", "Mirror every claim to new queue"),
            min_ink=8,
            min_left=min_left,
        )


async def test_dashboard_waits_for_delayed_arch_readiness(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = _ChromeProbe(monkeypatch)
    probe.init_js = DELAYED_ARCH_INIT_JS
    probe.pre_js = ARCH_READY_SNAPSHOT_PROBE
    probe.post_js = DASHBOARD_POST_PROBE
    base = await _serve_decision(tmp_path, _long_decision(), "lane-claims", "delayed-arch.db")
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "delayed-arch", size=(1280, 720), wait=live.READY, clip=_full_box
    )
    pre, probed = probe.pre[-1], probe.post[-1]
    delay = probed["archDelay"]
    assert delay is not None and delay["intercepted"] >= 1
    assert delay["sawLoadingAfterFonts"] is True and delay["fontsStatusAtLoading"] == "loaded"
    assert pre["released"] is True and pre["archStates"] == ["ready"], f"resolved before delayed arch finished: {pre}"
    assert pre["resolvedAt"] >= delay["releasedAt"], (pre, delay)
    assert delay["readyAt"] - delay["fontsReadyAt"] >= 400, (
        f"arch finished too early vs font-independent delay: {delay}"
    )
    assert len(probed["arches"]) == 1 and probed["arches"][0]["archState"] == "ready"
    _assert_text_visible(probed["arches"][0], expected=("API", "Old queue", "New queue"), min_ink=8)
    _assert_visual_captions(probed, ("Dual-write path",), min_left=190, max_bottom=probed["footer"]["rect"][1] + 2)
    _assert_story_paragraphs(
        probed,
        (
            "The new claims queue is built and green on staging.",
            "Handover opens Thursday; picking today unblocks both builders.",
        ),
    )
    _assert_text_visible(
        probed["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        min_left=190,
        max_bottom=probed["footer"]["rect"][1] + 2,
    )


@pytest.mark.parametrize(
    ("case", "page_id", "size", "height_bounds", "min_hits", "offscreen"),
    [
        ("kit-short-desk", "page-4", (1280, 720), (720, 1000), 5000, False),
        ("kit-short-mob", "page-4", (390, 720), (720, 1100), 2000, False),
        ("kit-long-desk", "page-5", (1280, 720), (1400, 16384), 5000, True),
        ("kit-long-mob", "page-5", (390, 720), (1400, 16384), 2000, True),
    ],
)
async def test_dashboard_custom_kit_pages_render_unclipped(
    tmp_path: Path,
    drawn: list[str],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    page_id: str,
    size: tuple[int, int],
    height_bounds: tuple[int, int],
    min_hits: int,
    offscreen: bool,
) -> None:
    base = await _serve_kit(tmp_path, f"{case}.db", check_docs=not offscreen and size[0] == 1280)
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
    probe.swatch = (190, 18, 60)

    await picture.capture(f"{base}#/page/{page_id}", tmp_path / case, size=size, wait=live.READY, clip=_full_box)
    probed = probe.post[-1]
    width, height = probed["imgSize"]
    assert width == size[0] and height_bounds[0] <= height < height_bounds[1]
    assert len(probed["frames"]) == 1 and probed["frames"][0]["kitState"] == "ready"
    frame = probed["frames"][0]
    assert not frame["pixels"]["oob"] and frame["pixels"]["hits"] > min_hits
    if offscreen:
        frect = frame["rect"]
        assert frect[1] > 720 and frect[3] - frect[1] >= 160
        if size[0] == 1280:
            assert frect[0] >= 190
        footer_top = probed["footer"]["rect"][1] + 2
        assert frect[3] <= footer_top
        _assert_text_visible(
            probed["lastSection"],
            expected=("Final rollout sign-off section.",),
            min_ink=8,
            min_top=frect[1],
            max_bottom=footer_top,
        )


async def test_dashboard_settles_empty_unmounted_and_failed_custom_mounts(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    base = await _serve_kit(tmp_path, "kit-failed.db")
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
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
    await picture.capture(
        f"{base}#/page/page-6", tmp_path / "kit-failed", size=(1280, 720), wait=empty_and_failed_wait, clip=_full_box
    )
    assert time.monotonic() - t0 < 15
    p_fail = probe.post[-1]
    assert p_fail["imgSize"][0] == 1280
    assert "empty" in p_fail["ccStates"] and None in p_fail["ccStates"]
    assert len(p_fail["frames"]) == 1 and p_fail["frames"][0]["kitState"] == "failed"


def _tall_arch() -> dict[str, object]:
    return {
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


def _tall_decision() -> dict[str, object]:
    return {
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
            {"kind": "visual", "visual": "arch", "caption": "Ten-stage pipeline", "source": json.dumps(_tall_arch())},
            {"kind": "text", "text": "\n\n".join(f"Paragraph {i}: Parity check notes." for i in range(1, 24))},
            {
                "kind": "options",
                "recommended": "Dual-write",
                "options": [{"label": "Copy once", "cost": "4m downtime"}, {"label": "Dual-write", "cost": "2 days"}],
            },
        ],
    }


def _mermaid_chart_decision() -> dict[str, object]:
    chart_spec = {
        "data": {"values": [{"stage": f"S{i}", "ms": i * 25 + 10} for i in range(1, 8)]},
        "mark": "bar",
        "encoding": {"x": {"field": "stage", "type": "nominal"}, "y": {"field": "ms", "type": "quantitative"}},
    }
    return {
        "title": "Mermaid and chart rollout check",
        "blocks": [
            {
                "kind": "story",
                "happened": "Both diagrams render on the decision page.",
                "matters": "Must finish rendering before layout is measured.",
            },
            {
                "kind": "visual",
                "visual": "mermaid",
                "caption": "Flow diagram",
                "source": (
                    "flowchart TD\n"
                    "  A[Ingress] --> B[Validate]\n"
                    "  B --> C[Dual Write]\n"
                    "  C --> D[Verify]\n"
                    "  D --> E[Cutover]"
                ),
            },
            {"kind": "visual", "visual": "chart", "caption": "Latency chart", "source": json.dumps(chart_spec)},
            {"kind": "text", "text": "\n\n".join(f"Paragraph {i}: Parity check notes." for i in range(1, 20))},
            {
                "kind": "options",
                "recommended": "Ship",
                "options": [{"label": "Ship", "cost": "1h"}, {"label": "Hold", "cost": "0"}],
            },
        ],
    }


def _pdf_extract_pages(pdf_bytes: bytes) -> list[str]:
    objs: dict[int, bytes] = {}
    i, n = 0, len(pdf_bytes)
    obj_re = re.compile(rb"(\d+)\s+\d+\s+obj\b")
    len_re = re.compile(rb"/Length\s+(\d+)(?!\s+\d+\s+R)")
    while m := obj_re.search(pdf_bytes, i):
        num, pos = int(m[1]), m.end()
        end_pos = pdf_bytes.find(b"endobj", pos)
        st_pos = pdf_bytes.find(b"stream", pos, end_pos if end_pos != -1 else n)
        if st_pos != -1:
            header = pdf_bytes[pos:st_pos]
            lm = len_re.search(header)
            ds = st_pos + 6
            if pdf_bytes[ds : ds + 2] == b"\r\n":
                ds += 2
            elif pdf_bytes[ds : ds + 1] in (b"\n", b"\r"):
                ds += 1
            if lm:
                end_pos = pdf_bytes.find(b"endobj", ds + int(lm[1]))
            else:
                es = pdf_bytes.find(b"endstream", ds)
                end_pos = pdf_bytes.find(b"endobj", es if es != -1 else ds)
        if end_pos == -1:
            break
        objs[num] = pdf_bytes[pos:end_pos]
        i = end_pos + 6

    def decode_stream(body: bytes) -> bytes:
        st = body.find(b"stream")
        if st == -1:
            return b""
        header, ds = body[:st], st + 6
        if body[ds : ds + 2] == b"\r\n":
            ds += 2
        elif body[ds : ds + 1] in (b"\n", b"\r"):
            ds += 1
        lm = len_re.search(header)
        if lm:
            raw = body[ds : ds + int(lm[1])]
        else:
            es = body.rfind(b"endstream")
            raw = body[ds:es].rstrip(b"\r\n") if es != -1 else b""
        if b"/FlateDecode" in header:
            try:
                return zlib.decompress(raw)
            except zlib.error:
                return raw
        return raw

    cmaps: dict[int, dict[str, str]] = {}
    for num, body in objs.items():
        if not (tm := re.search(rb"/ToUnicode\s+(\d+)\s+\d+\s+R", body)):
            continue
        cmap_data = decode_stream(objs.get(int(tm[1]), b""))
        table: dict[str, str] = {}
        for bm in re.finditer(rb"beginbfchar(.*?)endbfchar", cmap_data, re.S):
            for pair in re.finditer(rb"<([0-9A-Fa-f]+)>\s*<([0-9A-Fa-f]+)>", bm[1]):
                table[pair[1].decode().upper()] = bytes.fromhex(pair[2].decode()).decode("utf-16-be", "replace")
        for bm in re.finditer(rb"beginbfrange(.*?)endbfrange", cmap_data, re.S):
            for rng in re.finditer(
                rb"<([0-9A-Fa-f]+)>\s*<([0-9A-Fa-f]+)>\s*(?:<([0-9A-Fa-f]+)>|\[(.*?)\])", bm[1], re.S
            ):
                start, end, width = int(rng[1], 16), int(rng[2], 16), len(rng[1])
                if rng[3]:
                    base = int(rng[3], 16)
                    for k in range(end - start + 1):
                        table[f"{start + k:0{width}X}"] = chr(base + k)
                elif rng[4]:
                    for k, v in enumerate(re.findall(rb"<([0-9A-Fa-f]+)>", rng[4])):
                        table[f"{start + k:0{width}X}"] = bytes.fromhex(v.decode()).decode("utf-16-be", "replace")
        cmaps[num] = table

    def decode_hex(hex_str: str, cmap: dict[str, str]) -> str:
        hex_str = hex_str.upper()
        step = 4 if len(hex_str) % 4 == 0 and any(len(k) == 4 for k in cmap) else 2
        return "".join(cmap.get(hex_str[k : k + step], "") for k in range(0, len(hex_str), step))

    def parse_res(body: bytes) -> tuple[dict[str, int], dict[str, int]]:
        res_body = objs[int(rm[1])] if (rm := re.search(rb"/Resources\s+(\d+)\s+\d+\s+R", body)) else body
        fm = re.search(rb"/Font\s*<<(.*?)>>", res_body, re.S)
        fm_body = (
            fm[1] if fm else (objs[int(fr[1])] if (fr := re.search(rb"/Font\s+(\d+)\s+\d+\s+R", res_body)) else b"")
        )
        font_map = {fe[1].decode(): int(fe[2]) for fe in re.finditer(rb"(/F\d+)\s+(\d+)\s+\d+\s+R", fm_body)}
        xm = re.search(rb"/XObject\s*<<(.*?)>>", res_body, re.S)
        xm_body = (
            xm[1] if xm else (objs[int(xr[1])] if (xr := re.search(rb"/XObject\s+(\d+)\s+\d+\s+R", res_body)) else b"")
        )
        xobj_map = {xe[1].decode(): int(xe[2]) for xe in re.finditer(rb"(/X\d+)\s+(\d+)\s+\d+\s+R", xm_body)}
        return font_map, xobj_map

    def extract_stream(stream_bytes: bytes, font_map: dict[str, int], xobj_map: dict[str, int], seen: set[int]) -> str:
        content = stream_bytes.decode("latin1", "replace")
        cur_font: int | None = None
        parts: list[str] = []
        pat = r"(/F\d+)\s+[\d.]+\s+Tf|\[(.*?)\]\s*TJ|<([0-9A-Fa-f]+)>\s*Tj|\(([^)]*)\)\s*Tj|(/X\d+)\s+Do"
        for tok in re.finditer(pat, content, re.S):
            if tok[1]:
                cur_font = font_map.get(tok[1])
            elif tok[2] is not None:
                cmap = cmaps.get(cur_font, {}) if cur_font is not None else {}
                for piece in re.finditer(r"<([0-9A-Fa-f]+)>|(-?\d+(?:\.\d+)?)", tok[2]):
                    if piece[1]:
                        parts.append(decode_hex(piece[1], cmap))
                    elif float(piece[2]) < -180:
                        parts.append(" ")
            elif tok[3] is not None:
                parts.append(decode_hex(tok[3], cmaps.get(cur_font, {}) if cur_font is not None else {}))
            elif tok[4] is not None:
                parts.append(tok[4])
            elif tok[5] is not None:
                xnum = xobj_map.get(tok[5])
                if xnum and xnum not in seen and xnum in objs:
                    seen.add(xnum)
                    xb = objs[xnum]
                    if b"/Subtype /Form" in xb:
                        xf, xx = parse_res(xb)
                        parts.append(
                            "\n" + extract_stream(decode_stream(xb), font_map | xf, xobj_map | xx, seen) + "\n"
                        )
        return unicodedata.normalize("NFKC", "".join(parts))

    pages_text: list[str] = []
    for _, body in sorted(objs.items()):
        if not re.search(rb"/Type\s*/Page\b", body):
            continue
        font_map, xobj_map = parse_res(body)
        if not (cm := re.search(rb"/Contents\s+(\d+)\s+\d+\s+R", body)):
            continue
        pages_text.append(extract_stream(decode_stream(objs[int(cm[1])]), font_map, xobj_map, set()))
    return pages_text


async def test_dashboard_tall_ten_stage_decision_remeasures_after_resize_and_stays_bounded(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    base = await _serve_decision(tmp_path, _tall_decision(), "lane-claims", "tall-ten-stage.db")
    beats = (
        "The new claims queue is built and green on staging.",
        "Handover opens Thursday; picking today unblocks both builders.",
    )
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE

    # 390 px under CPU throttling: never clips bottom content.
    probe.cpu_throttle = 4
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "tall-390-throttled", size=(390, 720), wait=live.READY, clip=_full_box
    )
    probe.cpu_throttle = 1
    p_mob = probe.post[-1]
    assert p_mob["imgSize"][0] == 390 and p_mob["imgSize"][1] >= p_mob["scrollHeight"]
    _assert_story_paragraphs(p_mob, beats)
    assert len(p_mob["arches"]) == 1 and p_mob["arches"][0]["archState"] == "ready"
    arch_mob = p_mob["arches"][0]
    assert arch_mob["hidden"] is None and not arch_mob["pixels"]["oob"] and arch_mob["pixels"]["ink"] > 500
    assert arch_mob["canvasHeight"] >= 570
    _assert_visual_captions(p_mob, ("Ten-stage pipeline",), max_bottom=p_mob["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_mob["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        max_bottom=p_mob["footer"]["rect"][1] + 2,
    )

    # 390 px deterministic post-resize growth (576 -> 760 diagram cap raising document 4161 -> 4345).
    probe.resizes.clear()
    probe.init_js = """(() => {
      let nudged = false;
      window.addEventListener("resize", () => {
        if (nudged || window.innerHeight <= 720) return;
        nudged = true;
        for (const p of document.querySelectorAll("cc-page")) {
          const host = p.shadowRoot?.querySelector("[data-cc-arch-key]");
          if (host) host.style.width = `${host.getBoundingClientRect().width - 2}px`;
        }
      });
    })();"""
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "tall-390-grow", size=(390, 720), wait=live.READY, clip=_full_box
    )
    probe.init_js = None
    p_grow = probe.post[-1]
    assert len(probe.resizes) >= 3 and probe.resizes[0] == 720 and probe.resizes[-1] > probe.resizes[1]
    assert p_grow["arches"][0]["canvasHeight"] >= 750
    assert p_grow["imgSize"][0] == 390 and p_grow["imgSize"][1] == p_grow["scrollHeight"] >= 4300
    _assert_visual_captions(p_grow, ("Ten-stage pipeline",), max_bottom=p_grow["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_grow["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        max_bottom=p_grow["footer"]["rect"][1] + 2,
    )

    # 1280 px tall 10-stage decision page stays unclipped with sidebar offset.
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "tall-1280", size=(1280, 720), wait=live.READY, clip=_full_box
    )
    p_desk = probe.post[-1]
    assert p_desk["imgSize"][0] == 1280 and p_desk["imgSize"][1] >= p_desk["scrollHeight"]
    _assert_story_paragraphs(p_desk, beats)
    arch_desk = p_desk["arches"][0]
    assert arch_desk["hidden"] is None and not arch_desk["pixels"]["oob"] and arch_desk["pixels"]["ink"] > 500
    assert arch_desk["rect"][0] >= 190
    _assert_visual_captions(p_desk, ("Ten-stage pipeline",), min_left=190, max_bottom=p_desk["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_desk["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        min_left=190,
        max_bottom=p_desk["footer"]["rect"][1] + 2,
    )

    # Pathological vh-growing page remains strictly bounded in resize iterations and height cap.
    site = tmp_path / "grow-site"
    site.mkdir()
    (site / "grow.html").write_text(
        "<!doctype html><html><body style='margin:0'><div id='box' style='width:390px;height:1000px'></div>"
        "<script>"
        "const sync=()=>{const b=document.getElementById('box'),h=Math.max(1000,Math.ceil(window.innerHeight*1.3));"
        "b.style.height=h+'px';document.documentElement.dataset.drawn='390x'+h;};"
        "addEventListener('resize',sync);sync();"
        "</script></body></html>"
    )
    probe.post_js = None
    probe.resizes.clear()
    async with await asyncio.start_server(picture.served(site), "127.0.0.1", 0) as server:
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/grow.html"
        await picture.capture(url, tmp_path / "grow-bound", size=(390, 720), clip=_full_box)
    assert len(probe.resizes) == 5 and probe.resizes[0] == 720 and max(probe.resizes) <= 16384


@pytest.mark.parametrize(("tag", "size", "min_left"), [("mob", (390, 720), None), ("desk", (1280, 720), 190)])
async def test_dashboard_awaits_mermaid_and_chart_visuals_at_desktop_and_mobile(
    tmp_path: Path,
    drawn: list[str],
    monkeypatch: pytest.MonkeyPatch,
    tag: str,
    size: tuple[int, int],
    min_left: float | None,
) -> None:
    base = await _serve_decision(tmp_path, _mermaid_chart_decision(), "lane-claims", f"mc-{tag}.db")
    probe = _ChromeProbe(monkeypatch)
    probe.pre_js = """(() => {
      const visuals = [];
      for (const cp of document.querySelectorAll("cc-page")) {
        if (!cp.shadowRoot) continue;
        for (const v of cp.shadowRoot.querySelectorAll("[data-cc-visual-key]")) {
          visuals.push({
            kind: v.dataset.ccVisual ?? null,
            visualState: v.dataset.ccVisualState ?? null,
            hasSvg: Boolean(v.querySelector("svg")),
            hasCode: Boolean(v.querySelector(".cc-code-wrap")),
          });
        }
      }
      return { visuals };
    })()"""
    probe.post_js = DASHBOARD_POST_PROBE
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / f"mc-{tag}", size=size, wait=live.READY, clip=_full_box
    )
    pre_by_kind = {v["kind"]: v for v in probe.pre[-1]["visuals"]}
    assert set(pre_by_kind) == {"mermaid", "chart"}
    for kind in ("mermaid", "chart"):
        pv = pre_by_kind[kind]
        assert pv["visualState"] == "ready" and pv["hasSvg"] and not pv["hasCode"], (
            f"__ccuReady settled before {kind}: {pv}"
        )
    probed = probe.post[-1]
    assert probed["imgSize"][0] == size[0] and probed["imgSize"][1] >= probed["scrollHeight"]
    by_kind = {v["kind"]: v for v in probed["visuals"]}
    assert set(by_kind) == {"mermaid", "chart"}
    for kind, expected_labels in (("mermaid", ("Ingress", "Validate", "Cutover")), ("chart", ("S1", "S7"))):
        vis = by_kind[kind]
        assert vis["visualState"] == "ready" and vis["hasHosted"] and vis["hasSvg"] and not vis["hasCode"], vis
        assert not vis["pixels"]["oob"] and vis["pixels"]["ink"] > 200 and vis["rect"][3] - vis["rect"][1] >= 180, vis
        _assert_text_visible(vis, expected=expected_labels, min_ink=4, min_left=min_left)
    _assert_visual_captions(
        probed, ("Flow diagram", "Latency chart"), min_left=min_left, max_bottom=probed["footer"]["rect"][1] + 2
    )
    _assert_text_visible(
        probed["lastSection"],
        expected=("Ship", "Hold"),
        min_ink=8,
        min_top=720,
        min_left=min_left,
        max_bottom=probed["footer"]["rect"][1] + 2,
    )


async def test_dashboard_settles_failed_folded_and_hidden_visuals_without_hanging(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    edge_page = {
        "title": "Edge visuals page",
        "blocks": [
            {
                "kind": "visual",
                "visual": "mermaid",
                "caption": "Broken mermaid",
                "source": "flowchart TD\n A --> --> [",
            },
            {"kind": "visual", "visual": "chart", "caption": "Broken chart", "source": "{not valid json"},
            {
                "kind": "visual",
                "visual": "mermaid",
                "title": "Folded mermaid",
                "fold": True,
                "source": "flowchart TD\n  X[Folded] --> Y[Hidden]",
            },
            {
                "kind": "visual",
                "visual": "chart",
                "title": "Folded chart",
                "fold": True,
                "source": json.dumps(
                    {
                        "data": {"values": [{"x": "A", "y": 1}]},
                        "mark": "bar",
                        "encoding": {"x": {"field": "x"}, "y": {"field": "y"}},
                    }
                ),
            },
            {
                "kind": "visual",
                "visual": "arch",
                "title": "Folded arch",
                "fold": True,
                "source": json.dumps(_tall_arch()),
            },
            {
                "kind": "chart",
                "title": "Inline native chart",
                "data": [{"x": "Alpha", "y": 12}, {"x": "Beta", "y": 24}],
            },
            {"kind": "text", "text": "Bottom marker after edge visuals."},
        ],
    }
    base = await _serve_events(
        tmp_path,
        [
            ("owner.said", "sim/1", {"text": "edge visuals", "channel": "C1"}),
            ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            ("page", "ask-1", edge_page),
        ],
        "edge-visuals.db",
    )
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
    wait_with_stuck_hidden = (
        "(async () => {"
        "  await new Promise((r) => {"
        "    const s = () => (document.querySelector('#cc-page-view')?.shadowRoot ? r() : requestAnimationFrame(s));"
        "    s();"
        "  });"
        "  const sr = document.querySelector('#cc-page-view').shadowRoot;"
        "  const stuck = document.createElement('div');"
        "  stuck.style.display = 'none';"
        '  stuck.innerHTML = \'<figure data-cc-visual-key="stuck-none" data-cc-visual-state="loading"></figure>'
        '<div data-cc-arch-key="stuck-arch" data-arch-state="loading"></div>\';'
        "  const invis = document.createElement('figure');"
        "  invis.style.cssText = 'visibility:hidden;width:100px;height:40px';"
        "  invis.dataset.ccVisualKey = 'stuck-vis';"
        "  invis.dataset.ccVisualState = 'loading';"
        "  const fold = document.createElement('details');"
        "  fold.innerHTML = '<summary>Fold</summary>"
        '<figure data-cc-visual-key="stuck-fold" data-cc-visual-state="loading"></figure>\';'
        "  sr.append(stuck, invis, fold);"
        "  await window.__ccuReady();"
        "})()"
    )
    t0 = time.monotonic()
    await picture.capture(
        f"{base}#/page/page-3", tmp_path / "edge-visuals", size=(390, 720), wait=wait_with_stuck_hidden, clip=_full_box
    )
    assert time.monotonic() - t0 < 15
    probed = probe.post[-1]
    assert probed["imgSize"][0] == 390 and probed["imgSize"][1] >= probed["scrollHeight"]
    failed = [v for v in probed["visuals"] if v["visualState"] == "failed"]
    assert len(failed) == 2 and all(v["hasFailed"] for v in failed)
    for vis in failed:
        _assert_text_visible(vis, expected=("Picture could not be drawn.",), min_ink=8)
    native = [v for v in probed["visuals"] if v["kind"] == "chart" and v["visualState"] is None and v["hasSvg"]]
    assert len(native) == 1
    _assert_text_visible(
        probed["lastSection"],
        expected=("Bottom marker after edge visuals.",),
        min_ink=8,
        max_bottom=probed["footer"]["rect"][1] + 2,
    )


async def test_dashboard_actual_print_media_and_pdf_suppress_nav_and_preserve_screen_accessibility(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    pinned = json.loads((picture.SITE / "package.json").read_text())["dependencies"]["cc-ui"]
    assert pinned.endswith("#v0.4.7")
    app_css = (picture.SITE / "app.css").read_text()
    assert ".smap.printing" not in app_css and ".smap.printing" not in picture.PAGE

    dec_base = await _serve_decision(tmp_path, _tall_decision(), "lane-claims", "print-dec.db")
    kit_base = await _serve_kit(tmp_path, "print-kit.db")
    beats = (
        "The new claims queue is built and green on staging.",
        "Handover opens Thursday; picking today unblocks both builders.",
    )
    screen_a11y_probe = """(() => {
      const skip = document.querySelector(".skip-link"), sb = document.querySelector(".sidebar");
      const before = skip.getBoundingClientRect();
      skip.focus();
      const focused = document.activeElement === skip;
      const after = skip.getBoundingClientRect();
      skip.blur();
      return {
        skipDisplay: getComputedStyle(skip).display,
        skipPos: getComputedStyle(skip).position,
        skipText: skip.textContent.trim(),
        focused,
        beforeTop: before.top,
        afterRect: [after.left, after.top, after.right, after.bottom],
        sbDisplay: getComputedStyle(sb).display,
        sbPos: getComputedStyle(sb).position,
      };
    })()"""

    probe = _ChromeProbe(monkeypatch)
    forbidden_pdf = (
        "Skip to content",
        "unichat",
        "Owner’s workspace",
        "New ask",
        "Notifications",
        "Connected",
        "all keys",
        "Queue",
    )

    for tag, size in (("mob", (390, 720)), ("desk", (1280, 720))):
        # 1) Screen accessibility + real Chrome Page.printToPDF directly from screen-loaded decision page.
        probe.media = None
        probe.pre_js = screen_a11y_probe
        probe.post_js = None
        probe.print_pdf = True
        await picture.capture(
            f"{dec_base}#/page/page-dec-3", tmp_path / f"pdf-dec-{tag}", size=size, wait=live.READY, clip=_full_box
        )
        a11y = probe.pre[-1]
        assert a11y["skipDisplay"] != "none" and a11y["skipPos"] == "fixed" and a11y["skipText"] == "Skip to content"
        assert a11y["focused"] is True and a11y["beforeTop"] < 0
        al, at, ar, ab = a11y["afterRect"]
        assert 0 <= at < 40 and ar - al > 50 and ab - at > 20, a11y
        assert a11y["sbDisplay"] != "none" and a11y["sbPos"] == "sticky"

        dec_pages = _pdf_extract_pages(probe.pdfs[-1])
        assert len(dec_pages) >= 2, f"expected multi-page PDF at {size}, got {len(dec_pages)}"
        dec_text = re.sub(r"\s+", " ", "\n".join(dec_pages))
        for bad in forbidden_pdf:
            assert bad not in dec_text, f"{tag} decision PDF leaked nav text {bad!r}"
        for want in (
            "The new claims queue is built and green",
            "Handover opens Thursday",
            "Happy path",
            "Accept request",
            "Retry path",
            "Abort batch",
            "Ten-stage pipeline",
            "Paragraph 23",
            "Dual-write",
            "Copy once",
        ):
            assert want in dec_text, f"{tag} decision PDF missing {want!r}"

        # 2) Actual Chrome @media print screenshot: nav suppressed, full width, story lines/captions/options painted.
        probe.pre_js = None
        probe.print_pdf = False
        probe.media = "print"
        probe.post_js = DASHBOARD_POST_PROBE
        await picture.capture(
            f"{dec_base}#/page/page-dec-3", tmp_path / f"media-print-{tag}", size=size, wait=live.READY, clip=_full_box
        )
        p_pr = probe.post[-1]
        assert p_pr["imgSize"][0] == size[0] and p_pr["imgSize"][1] >= p_pr["scrollHeight"]
        assert p_pr["scrollWidth"] <= size[0]
        assert p_pr["skipLink"]["display"] == "none" and p_pr["sidebar"]["display"] == "none"
        assert p_pr["attentionBand"]["display"] == "none" and p_pr["footer"]["display"] == "none"
        assert p_pr["mainRect"][0] == 0 and abs(p_pr["mainRect"][4] - size[0]) <= 2
        _assert_story_paragraphs(p_pr, beats)
        assert len(p_pr["arches"]) == 1 and "printing" in (p_pr["arches"][0]["smapClass"] or "")
        arch = p_pr["arches"][0]
        _assert_text_visible(arch, expected=("Stage 0", "Stage 9"), min_ink=8)
        by_id = {s["story"]: s for s in arch["storylines"]}
        assert set(by_id) == {"happy", "retry"}
        _assert_text_visible(by_id["happy"], expected=("Happy path", "Accept request"), min_ink=8)
        _assert_text_visible(by_id["retry"], expected=("Retry path", "Abort batch"), min_ink=8)
        _assert_visual_captions(p_pr, ("Ten-stage pipeline",))
        _assert_text_visible(p_pr["lastSection"], expected=("Dual-write", "Copy once"), min_ink=8, min_top=720)

        # 3) Real Chrome Page.printToPDF of long custom kit page with offscreen applet.
        probe.media = None
        probe.post_js = None
        probe.print_pdf = True
        await picture.capture(
            f"{kit_base}#/page/page-5", tmp_path / f"pdf-kit-{tag}", size=size, wait=live.READY, clip=_full_box
        )
        kit_pages = _pdf_extract_pages(probe.pdfs[-1])
        assert len(kit_pages) >= 2
        kit_text = re.sub(r"\s+", " ", "\n".join(kit_pages))
        for bad in forbidden_pdf:
            assert bad not in kit_text, f"{tag} kit PDF leaked nav text {bad!r}"
        assert "Offscreen applet rendered" in kit_text and "Final rollout sign-off section." in kit_text


@pytest.mark.parametrize(
    ("tag", "size", "min_left", "min_long_h"), [("desk", (1280, 720), 190, 900), ("mob", (390, 720), None, 1000)]
)
async def test_dashboard_drive_cost_kit_pages_render_unclipped_past_720px(
    tmp_path: Path,
    drawn: list[str],
    monkeypatch: pytest.MonkeyPatch,
    tag: str,
    size: tuple[int, int],
    min_left: float | None,
    min_long_h: int,
) -> None:
    base = await _serve_kit(tmp_path, f"cost-kit-{tag}.db", check_docs=tag == "desk")
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE

    await picture.capture(
        f"{base}#/page/page-7", tmp_path / f"cost-short-{tag}", size=size, wait=live.READY, clip=_full_box
    )
    p_short = probe.post[-1]
    assert p_short["imgSize"][0] == size[0] and p_short["imgSize"][1] >= 720
    assert len(p_short["frames"]) == 1 and p_short["frames"][0]["kitState"] == "ready"
    f_short = p_short["frames"][0]
    assert not f_short["pixels"]["oob"] and f_short["pixels"]["ink"] > 500

    await picture.capture(
        f"{base}#/page/page-8", tmp_path / f"cost-long-{tag}", size=size, wait=live.READY, clip=_full_box
    )
    p_long = probe.post[-1]
    assert p_long["imgSize"][0] == size[0] and p_long["imgSize"][1] >= p_long["scrollHeight"]
    assert p_long["imgSize"][1] > min_long_h and p_long["imgSize"][1] > p_short["imgSize"][1]
    assert len(p_long["frames"]) == 1 and p_long["frames"][0]["kitState"] == "ready"
    f_long = p_long["frames"][0]
    frect = f_long["rect"]
    assert frect[1] > 720 and frect[3] - frect[1] >= 120
    if min_left is not None:
        assert frect[0] >= min_left
    assert frect[3] <= p_long["footer"]["rect"][1] + 2
    assert not f_long["pixels"]["oob"] and f_long["pixels"]["ink"] > 500


async def test_dashboard_forced_arch_growth_waits_past_main_thread_stall_before_capture(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    base = await _serve_decision(tmp_path, _tall_decision(), "lane-claims", "tall-stall.db")
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
    probe.init_js = """(() => {
      let nudged = false, stalled = false;
      const origST = window.setTimeout;
      window.setTimeout = function(fn, ms, ...args) {
        const id = origST.call(this, fn, ms, ...args);
        if (ms === 60 && nudged && !stalled) {
          stalled = true;
          requestAnimationFrame(() => requestAnimationFrame(() => {
            const t = performance.now();
            while (performance.now() - t < 150) {}
          }));
        }
        return id;
      };
      window.addEventListener("resize", () => {
        if (nudged || window.innerHeight <= 720) return;
        nudged = true;
        for (const p of document.querySelectorAll("cc-page")) {
          const host = p.shadowRoot?.querySelector("[data-cc-arch-key]");
          if (host) host.style.width = `${host.getBoundingClientRect().width - 2}px`;
        }
      });
    })();"""
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "tall-390-stall", size=(390, 720), wait=live.READY, clip=_full_box
    )
    p_grow = probe.post[-1]
    assert len(probe.resizes) >= 3 and probe.resizes[0] == 720 and probe.resizes[-1] > probe.resizes[1]
    assert p_grow["arches"][0]["canvasHeight"] >= 750
    assert p_grow["imgSize"][0] == 390 and p_grow["imgSize"][1] == p_grow["scrollHeight"] >= 4300
    _assert_visual_captions(p_grow, ("Ten-stage pipeline",), max_bottom=p_grow["footer"]["rect"][1] + 2)
    _assert_text_visible(
        p_grow["lastSection"],
        expected=("Dual-write", "Copy once"),
        min_ink=8,
        min_top=720,
        max_bottom=p_grow["footer"]["rect"][1] + 2,
    )


@pytest.mark.parametrize("mode", ["stalled", "flapping-grow"])
async def test_dashboard_stalled_or_flapping_frames_yield_image_within_single_deadline(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    stalled_applet = {
        "kind": "custom",
        "title": "Stalled applet",
        "height": 80,
        "code": "kit.live(() => new Promise(() => {}));",
    }
    base = await _serve_events(
        tmp_path,
        [
            ("owner.said", "sim/1", {"text": "stalled frame check", "channel": "C1"}),
            ("judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            (
                "page",
                "ask-1",
                {
                    "title": f"Unsettled frame ({mode})",
                    "blocks": [
                        {"kind": "text", "text": "\n\n".join(f"Section {i}: Parity notes." for i in range(1, 25))},
                        stalled_applet,
                        {"kind": "text", "text": "Bottom marker after unsettled frame."},
                    ],
                },
            ),
        ],
        f"unsettled-{mode}.db",
    )
    probe = _ChromeProbe(monkeypatch)
    probe.post_js = DASHBOARD_POST_PROBE
    if mode == "flapping-grow":
        probe.init_js = """(() => {
          setInterval(() => {
            for (const p of document.querySelectorAll("cc-page")) {
              const f = p.shadowRoot?.querySelector("iframe[data-cc-frame]");
              if (f) f.dataset.kitState = f.dataset.kitState === "ready" ? "drawing" : "ready";
            }
          }, 25);
          addEventListener("resize", () => {
            const m = document.getElementById("main");
            if (m) m.style.minHeight = `${Math.ceil(window.innerHeight * 1.25)}px`;
          });
        })();"""
    t0 = time.monotonic()
    _, png = await picture.capture(
        f"{base}#/page/page-3", tmp_path / f"unsettled-{mode}", size=(390, 720), wait=live.READY, clip=_full_box
    )
    assert time.monotonic() - t0 < 15
    assert png.startswith(b"\x89PNG\r\n\x1a\n")
    probed = probe.post[-1]
    assert probed["imgSize"][0] == 390 and probed["imgSize"][1] > 1200
    if mode == "stalled":
        assert len(probe.resizes) >= 2 and probed["imgSize"][1] >= probed["scrollHeight"]
        _assert_text_visible(
            probed["lastSection"],
            expected=("Bottom marker after unsettled frame.",),
            min_ink=8,
            min_top=720,
            max_bottom=probed["footer"]["rect"][1] + 2,
        )
    else:
        assert len(probe.resizes) == 5 and probed["imgSize"][1] > 2000


async def test_dashboard_queue_and_decision_page_lead_with_controls_then_authored_story_without_noise(
    tmp_path: Path, drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat import pages
    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log

    dec_a_doc = {
        "title": "Choose the write-ahead log format?",
        "blocks": [
            {
                "kind": "story",
                "happened": "Slack card summary text only.",
                "matters": "Slack card matters line.",
            },
            {
                "kind": "options",
                "recommended": "Segment files",
                "reason": "Zero extra services and linear recovery.",
                "options": [
                    {"label": "Segment files", "detail": "Append-only files on local disk"},
                    {"label": "Embedded KV", "detail": "B-tree store with compaction"},
                ],
            },
        ],
    }
    dec_b_doc = {
        "title": "Enable checksums on every frame?",
        "blocks": [
            {
                "kind": "story",
                "happened": "Frame corruption hit twice last week.",
                "matters": "Catches silent bit flips before replay.",
            },
            {
                "kind": "options",
                "recommended": "Verify always",
                "reason": "Overhead is under 1%.",
                "options": [
                    {"label": "Verify always", "detail": "CRC32C on every frame"},
                    {"label": "Sample 10%", "detail": "Spot-check frames only"},
                ],
            },
        ],
    }
    chart_spec = {
        "data": {"values": [{"format": "Segments", "ms": 12}, {"format": "KV", "ms": 48}]},
        "mark": "bar",
        "encoding": {"x": {"field": "format", "type": "nominal"}, "y": {"field": "ms", "type": "quantitative"}},
    }
    authored_doc = {
        "title": "Choose the write-ahead log format?",
        "summary": "Segment files keep crash recovery linear with no extra daemon.",
        "glance": {"tone": "warn", "status": "Waiting on your call", "next": "Pick format to start writer work"},
        "blocks": [
            {
                "kind": "custom",
                "title": "Recovery simulator",
                "height": 80,
                "code": (
                    "kit.live(() => kit.patch(document.getElementById('app'),"
                    "  '<div style=\"height:96px;background:#be123c;color:#fff;padding:14px;"
                    "font:600 16px sans-serif;border-radius:8px\">Interactive simulator ready</div>'));"
                ),
            },
            {"kind": "visual", "visual": "chart", "caption": "Replay latency", "source": json.dumps(chart_spec)},
            {"kind": "text", "title": "Benchmark notes", "text": "Measured 12ms replay.", "fold": True},
        ],
    }
    pages.check(authored_doc)

    at = 1797030000.0
    daemon = Daemon(Log(tmp_path / "focused-decision.db"), {}, now=lambda: at)
    daemon.submit("owner.said", "sim/1", {"text": "Design storage engine decisions", "channel": "C1"})
    ask_id = f"ask-{daemon.state.seq}"
    daemon.submit("judge.answered", ask_id, {"question": "route", "lane": "lane-engine", "channel": "C1"})
    daemon.submit("task", ask_id, {"brief": "Draft storage engine plan", "needs": {"node": "work"}})
    daemon.submit("decide", ask_id, {"doc": dec_a_doc})
    dec_a = f"dec-{daemon.state.seq}"
    daemon.submit("decide", ask_id, {"doc": dec_b_doc})
    dec_b = f"dec-{daemon.state.seq}"
    daemon.submit("page", "lane-engine", authored_doc | {"page": f"page-{dec_a}"})
    for label in ("File reviewed record-B3", "File reviewed record-B4", "File reviewed record-B5"):
        daemon.submit("task", ask_id, {"brief": label, "after": [dec_a]})

    view = web.project(daemon.state, at, drive=ask_id)
    assert view["queue"][0]["id"] == dec_a and view["queue"][1]["id"] == dec_b
    assert "holds up" in view["queue"][0]["why"] and len(view["queue"][0]["unlocks"]) >= 3

    try:
        base = (await web.Web(daemon).listen(0))[0]
        inspect_js = """(() => {
          const h1 = document.querySelector("#page-heading h1")?.textContent.trim() ?? "";
          const screen = document.getElementById("screen");
          const ctx = document.getElementById("context");
          const actions = screen?.querySelector(".decision-actions");
          const ccPage = screen?.querySelector("#cc-page-dec, #cc-page-view");
          const fold = screen?.querySelector("details.card-fold");
          const pager = document.querySelector(".queue-pager");
          const buttons = [...(actions?.querySelectorAll("button[data-answer]") ?? [])].map((b) => ({
            card: b.dataset.answer, value: b.dataset.value, disabled: b.disabled,
          }));
          const sr = ccPage?.shadowRoot;
          const folds = sr ? [...sr.querySelectorAll("details")].map((d) => ({
            summary: d.querySelector("summary")?.textContent.trim() ?? "", open: d.open,
          })) : [];
          const bodyText = `${document.getElementById("page-heading")?.innerText ?? ""}\\n${document.getElementById("page-tools")?.innerText ?? ""}\\n${screen?.innerText ?? ""}\\n${ctx?.hidden ? "" : (ctx?.innerText ?? "")}`;
          return {
            h1,
            titleCount: bodyText.split(h1).length - 1,
            bodyText,
            hasRail: Boolean(document.querySelector(".queue-rail")),
            ctxHidden: Boolean(ctx?.hidden),
            pagerText: pager?.innerText.replace(/\\s+/g, " ").trim() ?? "",
            ccPageId: ccPage?.id ?? null,
            ccPageTop: ccPage ? ccPage.getBoundingClientRect().top : null,
            actionsBottom: actions ? actions.getBoundingClientRect().bottom : null,
            recText: actions?.querySelector(".decision-rec")?.innerText.replace(/\\s+/g, " ").trim() ?? "",
            buttons,
            hasFold: Boolean(fold),
            foldOpen: Boolean(fold?.open),
            ccFolds: folds,
            hasAskLine: Boolean(screen?.querySelector(".page-ask")),
          };
        })()"""

        probe = _ChromeProbe(monkeypatch)
        probe.post_js = DASHBOARD_POST_PROBE
        probe.swatch = (190, 18, 60)

        # 1) Direct decision page leads with controls then authored story.
        probe.pre_js = inspect_js
        await picture.capture(
            f"{base}#/page/page-{dec_a}?drive={ask_id}",
            tmp_path / "direct-authored-page",
            size=(1280, 720),
            wait=live.READY,
            clip=_full_box,
        )
        direct = probe.pre[-1]
        direct_post = probe.post[-1]
        assert direct["h1"] == "Choose the write-ahead log format?" and direct["titleCount"] == 1
        assert not direct["hasAskLine"] and not direct["hasRail"] and direct["ctxHidden"]
        for noise in (
            "holds up",
            "In this queue",
            "What your call unlocks",
            "File reviewed record-B3",
            "Slack card summary text only.",
        ):
            assert noise not in direct["bodyText"], (noise, direct["bodyText"])
        assert "Segment files" in direct["recText"] and "Zero extra services and linear recovery." in direct["recText"]
        assert direct["buttons"] == [
            {"card": dec_a, "value": "Segment files", "disabled": False},
            {"card": dec_a, "value": "Embedded KV", "disabled": False},
        ]
        assert direct["ccPageId"] == "cc-page-view" and direct["actionsBottom"] <= direct["ccPageTop"] + 4
        assert direct["hasFold"] and not direct["foldOpen"]
        assert any("Benchmark notes" in f["summary"] and not f["open"] for f in direct["ccFolds"])
        assert len(direct_post["frames"]) == 1 and direct_post["frames"][0]["kitState"] == "ready"
        assert direct_post["frames"][0]["pixels"]["hits"] > 1000
        assert len(direct_post["visuals"]) == 1 and direct_post["visuals"][0]["visualState"] == "ready"

        # 2) Queue view: authored story, on-demand card fold, unauthored dec_b, and live answer.
        queue_flow = f"""(async () => {{
          const tick = () => new Promise((r) => setTimeout(r, 30));
          const snap = () => ({inspect_js});
          const initial = snap();
          const sr = document.querySelector("#cc-page-dec")?.shadowRoot;
          const kitState = sr?.querySelector("iframe[data-cc-frame]")?.dataset.kitState ?? null;
          const chartState = sr?.querySelector("[data-cc-visual-key]")?.dataset.ccVisualState ?? null;
          document.querySelector("details.card-fold > summary").click();
          await tick();
          await window.__ccuReady();
          const foldShadowText = document.querySelector("details.card-fold cc-page")?.shadowRoot?.textContent ?? "";
          document.querySelector('[data-step="1"]').click();
          await tick();
          await window.__ccuReady();
          const unauthored = snap();
          const unauthoredStory = document.querySelector(".card-story cc-page")?.shadowRoot?.textContent ?? "";
          document.querySelector('[data-step="-1"]').click();
          await tick();
          await window.__ccuReady();
          document.querySelector('button[data-answer="{dec_a}"][data-value="Segment files"]').click();
          for (let i = 0; i < 40; i++) {{
            if (document.querySelector("#page-heading h1")?.textContent.trim() === "Enable checksums on every frame?") break;
            await new Promise((r) => setTimeout(r, 50));
          }}
          await window.__ccuReady();
          return {{
            initial,
            kitState,
            chartState,
            foldShadowText,
            unauthored,
            unauthoredStory,
            afterAnswerH1: document.querySelector("#page-heading h1")?.textContent.trim() ?? "",
          }};
        }})()"""
        probe.pre_js = queue_flow
        await picture.capture(
            f"{base}#/queue?drive={ask_id}",
            tmp_path / "queue-focused-decision",
            size=(1280, 720),
            wait=live.READY,
            clip=_full_box,
        )
        flow = probe.pre[-1]
        q0 = flow["initial"]
        assert q0["h1"] == "Choose the write-ahead log format?" and q0["titleCount"] == 1
        assert not q0["hasRail"] and q0["ctxHidden"] and "1 / 2" in q0["pagerText"]
        for noise in (
            "holds up",
            "In this queue",
            "What your call unlocks",
            "File reviewed record-B3",
            "Slack card summary text only.",
        ):
            assert noise not in q0["bodyText"], (noise, q0["bodyText"])
        assert "Segment files" in q0["recText"] and "Zero extra services and linear recovery." in q0["recText"]
        assert q0["ccPageId"] == "cc-page-dec" and q0["actionsBottom"] <= q0["ccPageTop"] + 4
        assert flow["kitState"] == "ready" and flow["chartState"] == "ready"
        assert q0["hasFold"] and not q0["foldOpen"]
        assert "Slack card summary text only." in flow["foldShadowText"]
        assert any("Benchmark notes" in f["summary"] and not f["open"] for f in q0["ccFolds"])
        q1 = flow["unauthored"]
        assert q1["h1"] == "Enable checksums on every frame?" and q1["titleCount"] == 1
        assert q1["ccPageId"] is None and not q1["hasFold"]
        assert "Frame corruption hit twice last week." in flow["unauthoredStory"]
        assert "Verify always" in q1["recText"] and "Overhead is under 1%." in q1["recText"]
        assert flow["afterAnswerH1"] == "Enable checksums on every frame?"
        assert daemon.state[dec_a].answer == "Segment files"
    finally:
        if daemon.timer:
            daemon.timer.cancel()
        for task in daemon.running:
            task.cancel()
