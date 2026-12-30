from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).parent.parent
PACKAGE = ROOT / "cc_unichat"
SOURCES = [path for name in ("cc_unichat", "ccu") for path in (ROOT / name).rglob("*.py") if "voice" not in path.parts]
DASHBOARD = [
    ROOT / "dashboard/index.html",
    *(p for p in (ROOT / "dashboard/src").rglob("*") if p.is_file() and not p.name.endswith(".test.tsx")),
]


def test_the_package_stays_within_its_line_budget() -> None:
    assert sum(len(path.read_text().splitlines()) for path in SOURCES) <= 26188


def test_the_authored_dashboard_stays_within_its_line_budget() -> None:
    assert sum(len(path.read_text().splitlines()) for path in DASHBOARD) <= 5535


def test_nothing_sleeps_or_polls() -> None:
    offenders = [path.name for path in SOURCES if "sleep(" in path.read_text()]
    assert offenders == []


def test_the_skill_entry_and_its_description_stay_within_their_byte_budgets() -> None:
    entry = (PACKAGE / "plugin/skills/starting-drives/SKILL.md").read_bytes()
    assert len(entry) <= 4041
    assert len(entry.split(b"\n")[2].removeprefix(b"description: ")) <= 300
