from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

CHECK = Path(__file__).parent.parent / ".github" / "denylist.py"


def check(cwd: Path, *argv: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-I", str(CHECK), *argv], cwd=cwd, capture_output=True, text=True)


def line(kind: str, name: str) -> str:
    return check(Path.cwd(), "--add", kind, name).stdout.strip()


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    listed = [line("word", "pebble"), line("caps", "QXZ"), line("part", "dune-corp"), r"tail[0-9a-f]{6,}\.ts\.net"]
    (tmp_path / "denylist.txt").write_text("# guarded\n" + "\n".join(listed) + "\n")
    (tmp_path / "ok.md").write_text("Pebbles, qxz and dune are fine here.\n")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    return tmp_path


@pytest.mark.parametrize(
    ("text", "col", "entry"),
    [
        pytest.param("ask the Pebble team\n", 9, 2, id="a-word-in-any-case"),
        pytest.param("the QXZ owner\n", 5, 3, id="an-acronym-in-capitals"),
        pytest.param("x = load_DUNE_CORP_key()\n", 10, 4, id="a-part-inside-a-run-with-underscores"),
        pytest.param("see tail" + "0a1b2c.ts.net\n", 5, 5, id="a-generic-regex"),
    ],
)
def test_a_listed_name_fails_the_check_naming_where_without_spelling_it(
    tree: Path, text: str, col: int, entry: int
) -> None:
    (tree / "leak.py").write_text(text)
    subprocess.run(["git", "add", "-A"], cwd=tree, check=True)
    ran = check(tree, "--list", "denylist.txt")
    assert (ran.returncode, ran.stdout) == (1, f"leak.py:1:{col}: denylist line {entry}\n")


def test_a_clean_tree_passes_and_the_list_itself_is_never_read_as_a_leak(tree: Path) -> None:
    subprocess.run(["git", "add", "-A"], cwd=tree, check=True)
    assert check(tree, "--list", "denylist.txt").returncode == 0


@pytest.mark.parametrize(
    ("listed", "outside"),
    [
        pytest.param("word nothex\n", False, id="a-malformed-hash"),
        pytest.param("(unclosed\n", False, id="a-bad-regex"),
        pytest.param(None, False, id="no-list"),
        pytest.param("word " + "0" * 64 + "\n", True, id="not-a-git-tree"),
    ],
)
def test_a_check_that_cannot_run_fails_apart_from_a_leak(tmp_path: Path, listed: str | None, outside: bool) -> None:
    if listed is not None:
        (tmp_path / "list.txt").write_text(listed)
    if not outside:
        subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    ran = check(tmp_path, "--list", "list.txt")
    assert ran.returncode == 2 and ran.stderr.startswith("::error::the denylist check cannot run:")
