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


async def test_arch_picture_renders_all_story_blocks_with_and_without_start_story_or_path(
    tmp_path: Path, layers: tuple[Path, Path], drawn: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import re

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

    def readout(dom: str) -> str:
        match = re.search(r'<div class="smap-readout"[^>]*>.*?</div>(?=\s*</div>)', dom, re.S)
        assert match is not None
        return match.group(0)

    out_stories = await picture.draw("arch", json.dumps(base), pics)
    assert out_stories.is_file() and png_box(out_stories) == drawn_box(drawn[0])
    ro_stories = readout(drawn[0])
    assert 'data-story="placed"' in ro_stories and 'data-story="moved"' in ro_stories
    assert 'class="smap-story-dot ok"' in ro_stories and 'class="smap-story-dot pending"' in ro_stories
    assert "Write reaches logical db writer" in ro_stories and "Two-writer commit is open" in ro_stories
    assert '<li class="risk">' in ro_stories

    out_start = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed"}}), pics)
    assert out_start.is_file() and png_box(out_start) == drawn_box(drawn[1])
    ro_start = readout(drawn[1])
    assert ro_start.count("Write reaches logical db writer") == 1
    assert 'data-story="placed"' not in ro_start and 'data-story="moved"' in ro_start
    assert "Two-writer commit is open" in ro_start

    with_path = base | {
        "path": {
            "title": "Normal write",
            "steps": [{"from": "caller", "to": "w1", "say": "Send write"}],
        }
    }
    out_both = await picture.draw("arch", json.dumps(with_path), pics)
    assert out_both.is_file() and png_box(out_both) == drawn_box(drawn[2])
    ro_both = readout(drawn[2])
    assert 'class="smap-pathline"' in ro_both and "Normal write" in ro_both
    assert 'data-story="placed"' in ro_both and 'data-story="moved"' in ro_both

    out_node = await picture.draw("arch", json.dumps(base | {"start": {"story": "placed", "node": "w1"}}), pics)
    assert out_node.is_file() and png_box(out_node) == drawn_box(drawn[3])
    ro_node = readout(drawn[3])
    assert "Writer" in ro_node and ro_node.count("Write reaches logical db writer") == 1
    assert 'data-story="placed"' in ro_node and 'data-story="moved"' in ro_node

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
    ro_tall = readout(drawn[4])
    assert 'data-story="happy"' in ro_tall and 'data-story="retry"' in ro_tall and '<li class="stop">' in ro_tall


async def test_dashboard_kit_pages_render_unclipped_past_720px_on_short_and_long_layouts(
    tmp_path: Path, drawn: list[str]
) -> None:
    import zlib

    from cc_unichat.daemon import Daemon
    from cc_unichat.log import Log
    from cc_unichat.model import Event, State
    from cc_unichat.reduce import reduce
    from cc_unichat.spend import BUDGET, DEFAULT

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
    short_png = await live.shot(short_dec, short_dir, "page-dec-3")
    short_w, short_h = png_box(short_png)
    assert short_w == 1280 and 720 <= short_h < 1200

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
                "rows": [[f"Metric {i}", f"Old {i}", f"New {i}"] for i in range(1, 8)],
            },
            {"kind": "visual", "visual": "arch", "caption": "Dual-write path", "source": json.dumps(arch_doc)},
            {"kind": "text", "text": "\n\n".join(f"Paragraph {i}: Parity check notes." for i in range(1, 10))},
            {
                "kind": "options",
                "recommended": "Dual-write",
                "options": [{"label": "Copy once", "cost": "4m downtime"}, {"label": "Dual-write", "cost": "2 days"}],
            },
        ],
    }
    (long_dir := tmp_path / "long").mkdir()
    long_png = await live.shot(long_dec, long_dir, "page-dec-3")
    long_w, long_h = png_box(long_png)
    assert long_w == 1280 and long_h > 1500 and long_h > short_h

    state, at = State(), 1797030000.0
    events = [
        ("budget.configured", BUDGET, dict(DEFAULT)),
        ("owner.said", "sim/1", {"text": "audit cost and rollout", "channel": "C1"}),
        ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (
            "page",
            "ask-2",
            {"title": "Short custom kit page", "blocks": [{"kind": "text", "text": "Short note."}, {"kind": "cost"}]},
        ),
        (
            "page",
            "ask-2",
            {
                "title": "Long custom kit page",
                "blocks": [
                    {"kind": "text", "text": "\n\n".join(f"Section {i}: Rollout notes." for i in range(1, 18))},
                    {"kind": "cost"},
                ],
            },
        ),
    ]
    for seq, (kind, subject, data) in enumerate(events, 1):
        state, _ = reduce(state, Event(seq, at, kind, subject, data))
    daemon = Daemon(Log(tmp_path / "kit.db"), {})
    daemon.state = state
    base = (await web.Web(daemon).listen(0))[0]

    def full_box(dom: str) -> tuple[int, int]:
        m = (d := picture.DRAWN.search(dom)) and picture.SIZE.fullmatch(d[1])
        return (int(m[1]), int(m[2])) if m else (1280, 720)

    def below_fold(png: bytes, height: int) -> bytes:
        idat_parts, pos = [], 8
        while pos + 8 <= len(png):
            clen = struct.unpack(">I", png[pos : pos + 4])[0]
            if png[pos + 4 : pos + 8] == b"IDAT":
                idat_parts.append(png[pos + 8 : pos + 8 + clen])
            pos += 12 + clen
        raw = zlib.decompress(b"".join(idat_parts))
        return raw[720 * (len(raw) // height) :]

    _, short_kit_png = await picture.capture(
        f"{base}#/page/page-4", tmp_path / "kit-short-desk", size=(1280, 720), wait=live.READY, clip=full_box
    )
    short_kit_w, short_kit_h = struct.unpack(">II", short_kit_png[16:24])
    assert short_kit_w == 1280 and 720 <= short_kit_h < 900

    _, short_mob_png = await picture.capture(
        f"{base}#/page/page-4", tmp_path / "kit-short-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    short_mob_w, short_mob_h = struct.unpack(">II", short_mob_png[16:24])
    assert short_mob_w == 390 and 720 <= short_mob_h < 1000

    _, kit_png = await picture.capture(
        f"{base}#/page/page-5", tmp_path / "kit-desk", size=(1280, 720), wait=live.READY, clip=full_box
    )
    kit_w, kit_h = struct.unpack(">II", kit_png[16:24])
    assert kit_w == 1280 and kit_h > 900 and kit_h > short_kit_h
    assert len(set(below_fold(kit_png, kit_h))) > 16

    _, mob_png = await picture.capture(
        f"{base}#/page/page-5", tmp_path / "kit-mob", size=(390, 720), wait=live.READY, clip=full_box
    )
    mob_w, mob_h = struct.unpack(">II", mob_png[16:24])
    assert mob_w == 390 and mob_h > 1000 and mob_h > short_mob_h
    assert len(set(below_fold(mob_png, mob_h))) > 16
