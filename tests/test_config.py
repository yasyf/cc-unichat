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
        self.pre: list[dict[str, object]] = []
        self.post: list[dict[str, object]] = []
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
            if self.init_js and not self._busy and method == "Page.navigate":
                self._busy = True
                try:
                    await real_call(dt, "Page.addScriptToEvaluateOnNewDocument", {"source": self.init_js}, session)
                finally:
                    self._busy = False
            if self.post_js and not self._busy and method == "Page.captureScreenshot":
                self._busy = True
                try:
                    probed = await real_eval(dt, self.post_js, session)
                    shot = await real_call(dt, method, params, session)
                    specs: list[dict[str, object]] = []
                    targets: list[tuple[list[object] | dict[str, object], int | str]] = []
                    _collect_region_specs(probed, specs, targets, self.swatch)
                    expr = f"{_MEASURE_PNG_JS}({json.dumps(shot['data'])}, {json.dumps(specs)})"
                    measured = await real_eval(dt, expr, session)
                    for (container, key), stat in zip(targets, measured["stats"], strict=True):
                        container[key] = stat  # type: ignore[index]
                    probed |= {"imgSize": measured["imgSize"], "scale": measured["scale"]}
                    self.post.append(probed)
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
  const sidebar = document.querySelector(".sidebar"), ccPages = [...document.querySelectorAll("cc-page")];
  const storyPs = [], frames = [], arches = [], captions = [], sections = [];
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
      arches.push({{
        ...boxInfo(a),
        archState: a.dataset.archState ?? null,
        runs: svgTextRuns(a),
        storylines: [...a.querySelectorAll(".smap-storyline")].map(withRuns),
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
  return {{
    viewport: [window.innerWidth, window.innerHeight], scrollHeight: document.documentElement.scrollHeight,
    sidebar: sidebar ? boxInfo(sidebar) : null, footer: footer ? boxInfo(footer) : null,
    ccStates: ccPages.map((p) => p.dataset.ccState ?? null), archDelay: window.__archDelay ?? null,
    storyPs, frames, arches, captions, lastSection: sections.length ? sections[sections.length - 1] : null,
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
  const orig = document.fonts.load.bind(document.fonts);
  const state = (window.__archDelay = { calls: 0, sawLoading: false, startedAt: 0, readyAt: 0 });
  document.fonts.load = (...args) => {
    state.calls += 1;
    if (!state.startedAt) state.startedAt = performance.now();
    return new Promise((resolve) => setTimeout(() => orig(...args).then(resolve), 220));
  };
  const poll = () => {
    for (const cp of document.querySelectorAll("cc-page")) {
      const arch = cp.shadowRoot?.querySelector("[data-cc-arch-key]");
      if (arch?.dataset.archState === "loading") state.sawLoading = true;
      if (arch?.dataset.archState === "ready") { state.readyAt = performance.now(); return; }
    }
    requestAnimationFrame(poll);
  };
  requestAnimationFrame(poll);
})();"""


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
    if check_docs:
        pages.check(short_kit)
        pages.check(long_kit)
    return await _serve_events(
        tmp_path,
        [
            ("budget.configured", BUDGET, dict(DEFAULT)),
            ("owner.said", "sim/1", {"text": "audit cost and rollout", "channel": "C1"}),
            ("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
            ("page", "ask-2", short_kit),
            ("page", "ask-2", long_kit),
            ("page", "ask-2", {"title": "Failed mount page", "blocks": [failing_applet]}),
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
    probe.post_js = DASHBOARD_POST_PROBE
    base = await _serve_decision(tmp_path, _long_decision(), "lane-claims", "delayed-arch.db")
    await picture.capture(
        f"{base}#/page/page-dec-3", tmp_path / "delayed-arch", size=(1280, 720), wait=live.READY, clip=_full_box
    )
    probed = probe.post[-1]
    delay = probed["archDelay"]
    assert delay is not None and delay["calls"] >= 1 and delay["sawLoading"] is True
    assert delay["readyAt"] - delay["startedAt"] >= 180, f"settled before delayed arch finished: {delay}"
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
    import time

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
