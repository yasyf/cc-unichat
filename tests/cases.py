from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from cc_unichat import prcard
from cc_unichat.doc import Doc, Visual
from cc_unichat.slack import Drawn, View, layout
from tests.changes import ONE, QUEUE, STACK
from tests.test_reduce import Story

GOLDEN = Path(__file__).parent / "golden"
DECISION = "dec-7"
PR = "https://github.com/acme/queue/pull/412"
CARD = "https://acme.slack.com/archives/C1/p1700000000000100"
MERGE = {"kind": "options", "options": [{"label": "Merge"}, {"label": "Hold"}], "recommended": "Merge"}
TEXT = """## Where it stands
The **queue** fix is up as {https://github.com/acme/queue/pull/412|the claims PR}. Your pick waits on \
{dec-3|the release question}; {dec-2|yesterday's pick} chose Friday.
- the plan: [step 7](https://example.com/plan#7)
- the run log: https://ci.example.com/runs/88
- `claims` - one row per claim, **`hosts` and [the map](https://example.com/map)** included
```
if a < b && b > c: claim()
```"""
QUESTION = {
    "title": "Ship the queue fix today or with Friday's release?",
    "blocks": [
        {
            "kind": "story",
            "happened": "The claims fix is green and {https://github.com/acme/queue/pull/412|its PR} is approved.",
            "matters": "Friday's release freezes at noon; a fix shipped alone today skips the release candidate.",
            "rulings": ["a hotfix that skips the RC only when I ask or for an incident"],
        },
        {
            "kind": "table",
            "columns": ["Option", "Ships", "Skips the RC"],
            "rows": [["Today", "in an hour", "✓"], ["Friday", "Friday noon", "—"]],
        },
        {
            "kind": "options",
            "options": [
                {"label": "Ship today", "detail": "A hotfix release of this PR alone.", "cost": "skips the RC"},
                {"label": "Wait for Friday", "detail": "It rides the regular release."},
            ],
            "recommended": "Wait for Friday",
        },
    ],
}
YES_NO = {
    "title": "Restart the stuck builder?",
    "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}],
}
VISUAL = {"kind": "visual", "visual": "mermaid", "source": "flowchart LR\n  A --> B", "caption": "Where a claim goes"}


def saved(drawn: Drawn) -> dict[str, Any]:
    return {"text": drawn.text, "blocks": drawn.blocks}


def rendered(name: str) -> list[dict[str, Any]]:
    return json.loads((GOLDEN / f"{name}.rendered.json").read_text())["blocks"]


def said(*blocks: dict[str, Any], view: View | None = None) -> dict[str, Any]:
    return saved(layout(Doc.of({"blocks": list(blocks)}), view or View()))


def asked(raw: dict[str, Any], view: View) -> dict[str, Any]:
    return saved(layout(Doc.of(raw), view))


def change(name: str, fields: dict[str, Any], **view: Any) -> dict[str, Any]:
    raw = {"blocks": [{"kind": "change", "change": "change-1"}, MERGE]}
    cards = {"change-1": rendered(name)} if name else {}
    return asked(raw, View(DECISION, changes={"change-1": fields}, cards=cards, **view))


def merged() -> dict[str, Any]:
    return change("", asdict(replace(QUEUE, status="merged")))


def visual() -> dict[str, Any]:
    picture = Path("/pictures/5f2c.png")
    drawn = Visual(VISUAL["visual"], VISUAL["source"], VISUAL["caption"])
    return said({"kind": "text", "text": "How a claim flows."}, VISUAL, view=View(pictures={drawn: picture}))


def loader() -> list[dict[str, Any]]:
    story = Story()
    story("owner.said", CARD, text="where is the claims fix?", channel="C1")
    story("judge.answered", "ask-1", question="route", lane="lane-a", channel="C1")
    story("say", "ask-1", doc={"blocks": [{"kind": "text", "text": "In review."}]}, done=True)
    story("judge.answered", "post-3", question="post")
    story("run.ended", "run-2", outcome="ok")
    return [dict(effect.data) for effect in story.effects if effect.kind == "status"]


CASES: dict[str, Callable[[], Any]] = {
    "text": lambda: said({"kind": "text", "text": TEXT}, view=View(links={PR: PR, "dec-2": CARD})),
    "story": lambda: said(QUESTION["blocks"][0]),
    "table": lambda: said(QUESTION["blocks"][1]),
    "visual": visual,
    "status": lambda: said({"kind": "status", "state": "working", "text": "Rebasing {dec-2|the stack} on main."}),
    "options-rich": lambda: asked(QUESTION, View(DECISION)),
    "options-yes-no": lambda: asked(YES_NO, View(DECISION)),
    "decision-answered": lambda: asked(QUESTION, View(DECISION, answer="Wait for Friday")),
    "pr-card.input": lambda: prcard.card(ONE, DECISION, Doc.of({"title": "t", "blocks": [MERGE]}).options),
    "stack-card.input": lambda: prcard.card(STACK, DECISION, Doc.of({"title": "t", "blocks": [MERGE]}).options),
    "pr-card": lambda: change("pr-card", ONE),
    "stack-card": lambda: change("stack-card", STACK),
    "pr-card.answered": lambda: change("", ONE, answer="Merge"),
    "pr-card.merged": merged,
    "loader": loader,
}


if __name__ == "__main__":
    for name, case in CASES.items():
        (GOLDEN / f"{name}.json").write_text(json.dumps(case(), indent=2, ensure_ascii=False) + "\n")
