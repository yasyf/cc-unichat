from __future__ import annotations

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from cc_unichat import cli, pages
from cc_unichat.cli import main
from cc_unichat.daemon import refusal
from cc_unichat.doc import Doc, DocError, check_options
from cc_unichat.log import Log
from cc_unichat.slack import View, layout
from tests.cases import QUESTION, YES_NO
from tests.test_reduce import routed

TEXT = {"kind": "text", "text": "hi"}
TABLE = {"kind": "table", "columns": ["a"], "rows": [["1"]]}
LEGACY_OPTIONS = {
    "title": "Which ellipsis?",
    "blocks": [
        {
            "kind": "options",
            "options": [
                {"label": "Keep single …", "description": "No change; truncate stays as merged."},
                {"label": "Use three dots", "detail": "ASCII ... instead of …."},
            ],
        }
    ],
}


def options(*labels: str, **more: str) -> dict:
    return {"kind": "options", "options": [{"label": label} for label in labels], **more}


@pytest.mark.parametrize(
    "raw",
    [
        {},
        {"blocks": []},
        {"blocks": [{"kind": "poem", "text": "hi"}]},
        {"title": "Q?", "blocks": [options("Yes", "Yes")]},
        {"title": "Q?", "blocks": [options("Yes", "A label far too long to fit on one button")]},
        {"title": "Q?", "blocks": [options("Yes", "No", recommended="Maybe")]},
        {"blocks": [options("Yes", "No")]},
        {"title": "Q?", "blocks": [options("Yes", "No"), options("A", "B")]},
        {"blocks": [TABLE, TABLE]},
        {"blocks": [{"kind": "table", "columns": ["a", "b"], "rows": [["1"]]}]},
        {"blocks": [{"kind": "change", "change": "change-1"}, TEXT]},
        {"blocks": [{"kind": "visual", "visual": "gif", "source": "x", "caption": "c"}]},
        {"blocks": [{"kind": "status", "state": "fine", "text": "x"}]},
        {"title": "x" * 151, "blocks": [TEXT]},
    ],
)
def test_a_doc_that_cannot_draw_is_refused_at_the_boundary(raw: dict) -> None:
    with pytest.raises(DocError):
        Doc.of(raw)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(
            {"blocks": [{"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  a --> b"}]},
            "visual.*lacks caption",
            id="visual-missing-caption",
        ),
        pytest.param(
            {"blocks": [{"kind": "table", "columns": ["Item"]}]},
            "table.*lacks rows",
            id="table-missing-rows",
        ),
        pytest.param(
            {"blocks": [{"kind": "visual", "visual": "mermaid", "source": "a --> b", "caption": 123}]},
            "visual.*caption",
            id="visual-wrong-caption-type",
        ),
        pytest.param(
            {"blocks": [{"kind": "poem", "text": "hi"}]},
            "not a doc block",
            id="unknown-kind",
        ),
    ],
)
def test_a_known_block_missing_a_field_names_the_field(raw: dict, expected: str) -> None:
    with pytest.raises(DocError, match=expected):
        Doc.of(raw)


def test_an_option_with_an_unknown_key_is_refused_by_the_cli_naming_the_allowed_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    for tool in ("decide", "say", "page"):
        result = CliRunner().invoke(main, [tool, "ask-1", json.dumps(LEGACY_OPTIONS)])
        assert result.exit_code == 2
        assert all(key in result.output for key in ("label", "detail", "cost", "quiet"))
        assert "description" in result.output
    opts = [{"label": "Go"}, {"label": "Later", "quiet": True}]
    quiet = {"title": "Ready?", "blocks": [{"kind": "options", "options": opts}]}
    assert CliRunner().invoke(main, ["decide", "ask-1", json.dumps(quiet)]).exit_code != 2


def test_replaying_a_log_with_an_unknown_option_key_records_no_doc_error_and_draws_the_card(tmp_path: Path) -> None:
    log = Log(tmp_path / "log.db")
    events = [
        (1.0, "owner.said", "https://acme.slack.com/archives/C1/p1", {"text": "Which ellipsis?", "channel": "C1"}),
        (2.0, "judge.answered", "ask-1", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "decide", "ask-1", {"doc": LEGACY_OPTIONS}),
        (4.0, "post.published", "post-3", {"ref": "https://acme.slack.com/archives/C1/p2", "drawn": "deadbeef"}),
        (5.0, "say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "Ready when you pick."}]}}),
        (6.0, "judge.answered", "post-5", {"question": "post"}),
    ]
    log.db.executemany(
        "insert into events (at, kind, subject, data) values (?, ?, ?, ?)",
        [(at, kind, subject, json.dumps(data)) for at, kind, subject, data in events],
    )
    state = log.replay()
    assert dict(state.defects) == {}

    drawn = layout(Doc.of(state["dec-3"].doc), View("dec-3"))
    assert drawn.text == "🙋 Which ellipsis?"
    assert drawn.blocks[0]["text"]["text"] == "🙋 Which ellipsis?"
    assert [b["type"] for b in drawn.blocks] == ["header", "section", "actions"]
    assert drawn.blocks[1]["text"]["text"] == "*Use three dots*\nASCII ... instead of …."
    assert drawn.blocks[1]["accessory"]["text"]["text"] == "Use three dots"
    assert [e["text"]["text"] for e in drawn.blocks[2]["elements"]] == ["Keep single …", "Other"]


def test_a_doc_names_every_subject_its_words_refer_to() -> None:
    assert list(Doc.of(QUESTION).refs) == ["https://github.com/acme/queue/pull/412"]


@pytest.mark.parametrize(
    ("tool", "doc", "refused"),
    [
        ("say", {"blocks": [TEXT]}, False),
        ("say", YES_NO, True),
        ("say", {"blocks": [{"kind": "text"}]}, True),
        ("decide", {"title": "Q?", "blocks": [TEXT]}, True),
    ],
)
def test_say_and_decide_check_the_doc_before_it_reaches_the_daemon(
    tool: str, doc: dict, refused: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    result = CliRunner().invoke(main, [tool, "ask-1", json.dumps(doc)])
    assert (result.exit_code == 2) is refused


def test_a_recommended_option_needs_a_reason_at_the_daemon(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    missing = {"title": "Ship?", "blocks": [options("Yes", "No", recommended="Yes")]}
    blank = {"title": "Ship?", "blocks": [options("Yes", "No", recommended="Yes", reason="   ")]}
    with_reason = {"title": "Ship?", "blocks": [options("Yes", "No", recommended="Yes", reason="All tests pass")]}
    orphan = {"title": "Ship?", "blocks": [options("Yes", "No", reason="No pick named")]}

    with pytest.raises(DocError):
        Doc.of(orphan)
    assert Doc.of(with_reason).options.reason == "All tests pass"
    assert "All tests pass" in list(Doc.of(with_reason).texts)

    for bad in (missing, blank):
        with pytest.raises(DocError, match="reason"):
            check_options(bad, reasons=True)
        check_options(bad)
        pages.check(bad)
        res = CliRunner().invoke(main, ["decide", "ask-1", json.dumps(bad)])
        assert res.exit_code != 2, res.output
    check_options(with_reason, reasons=True)

    story = routed()
    assert "reason" in (refusal(story.state, {"kind": "decide", "subject": "ask-1", "data": {"doc": missing}}) or "")
    assert refusal(story.state, {"kind": "decide", "subject": "ask-1", "data": {"doc": with_reason}}) is None


def test_doc_limit_rejections_identify_field_and_exact_bounds_around_limits() -> None:
    for n in (149, 150):
        assert len(Doc.of({"title": "t" * n, "blocks": [TEXT]}).title) == n
    with pytest.raises(DocError) as title_err:
        Doc.of({"title": "t" * 151, "blocks": [TEXT]})
    assert str(title_err.value) == "title: 151 characters exceeds max 150 characters"

    for n in (1, 29, 30):
        Doc.of({"title": "Pick?", "blocks": [options("a" * n, "ok")]})
    for n in (0, 31):
        with pytest.raises(DocError) as label_err:
            Doc.of({"title": "Pick?", "blocks": [options("ok", "a" * n)]})
        assert str(label_err.value) == f"options[1]['label']: {n} characters (1 to 30 characters)"
