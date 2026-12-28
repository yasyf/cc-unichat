from __future__ import annotations

from pathlib import Path

PACKAGE = Path(__file__).parent.parent / "cc_unichat"
SOURCES = [path for path in PACKAGE.rglob("*.py") if "voice" not in path.parts]


def test_the_package_stays_within_its_line_budget() -> None:
    assert sum(len(path.read_text().splitlines()) for path in SOURCES) <= 16703


def test_nothing_sleeps_or_polls() -> None:
    offenders = [path.name for path in SOURCES if "sleep(" in path.read_text()]
    assert offenders == []


def test_the_skill_entry_and_its_description_stay_within_their_byte_budgets() -> None:
    entry = (PACKAGE / "plugin/skills/starting-drives/SKILL.md").read_bytes()
    assert len(entry) <= 16771
    assert len(entry.split(b"\n")[2].removeprefix(b"description: ")) <= 16771
