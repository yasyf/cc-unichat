from __future__ import annotations

from dataclasses import asdict

from cc_unichat.changes import Change

QUEUE = Change(
    id="acme/queue#412",
    wait=None,
    repo="acme/queue",
    number=412,
    ask="ask-1",
    lane="lane-a",
    head="4" * 40,
    active=0.0,
    title="queue: ⚡ claim every host in one call",
    body=(
        "## Summary\nThe queue claims all the hosts a task needs in one call instead of one call per host.\n\n"
        "## Refresher\nA task names the hosts it needs; the queue claims each before the task starts.\n\n"
        "## What you'll hate most\nIt adds a `claims` column that the old reader ignores (see 4f9e2a1c).\n\n"
        "## Against the plan\nNone.\n\n"
        "<!-- bot: hidden -->\n\n"
        "Co-Authored-By: someone <a@b.c>"
    ),
    lead={"why": "Each claim waited on a round trip, so a 12-host task took 9 seconds to start."},
)
ONE = asdict(QUEUE)

STACK = {
    "head": "5" * 40,
    "prs": [
        {
            "url": "https://github.com/acme/queue/pull/420",
            "title": "feat(queue): a claims table",
            "state": "OPEN",
            "body": (
                "## The stack\nClaim hosts in one round trip\n"
                "The queue records every claim in one table, then claims a task's hosts with one call.\n\n"
                "## Summary\nAdds the claims table and its writer.\n\n"
                "## How old data moves\nNo rows move: the table starts empty and old claims expire in an hour."
            ),
            "comments": ["## Refresher\nClaims used to live on the host row itself."],
            "lead": {"headline": "A claims table", "what": "One row per claim, written when a task starts."},
            "staging": "",
        },
        {
            "url": "https://github.com/acme/queue/pull/421",
            "title": "fix(queue): claim in one call",
            "state": "OPEN",
            "body": "## Summary\nThe queue claims a task's hosts with one insert.",
            "comments": [],
            "lead": {},
            "staging": "",
        },
    ],
}
