from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import click
from stub_log import log_call, next_seq

sys.path.insert(0, os.environ["EVAL_PACKAGE"])
from cc_unichat import cli, pages  # noqa: E402

pages.MODULES = Path(os.environ["EVAL_UI_MODULES"])


async def _already_installed() -> None:
    return None


# ccu/cli.py check_doc("page") calls asyncio.run(pages.install()), whose to_thread() deadlocks in codex's sandbox.
pages.install = _already_installed

ARGS = sys.argv[1:]
VERB = " ".join(["ccu", *ARGS[: 2 if ARGS[:1] == ["context"] else 1]])
REPLIES = {"say": ("post", "post"), "task": ("task", "task"), "lane.asked": ("ask", "ask")}


def find_in_projection(projection: dict[str, Any], subject: str) -> Any | None:
    items: list[dict[str, Any]] = []
    if isinstance(subj := projection.get("subject"), dict):
        items.append(subj)
    for bucket in ("open", "tasks", "rulings"):
        items += [item for item in projection.get(bucket, ()) if isinstance(item, dict)]
    for item in items:
        if item.get("id") == subject or f"{item.get('repo')}#{item.get('number')}" == subject:
            return item
    if lane_items := [item for item in items if item.get("lane") == subject]:
        return {"id": subject, "lane": subject, "items": lane_items, "brief": projection.get("brief")}
    return None


def case_file() -> dict[str, Any]:
    return json.loads(Path(os.environ["EVAL_CASE_FILE"]).read_text(encoding="utf-8"))


def shown(subject: str, data: dict[str, Any]) -> Any:
    case = case_file()
    overrides, projection = case.get("show") or {}, case.get("projection") or {}
    if subject in overrides:
        return overrides[subject]
    if not subject and not data.get("list") and not data.get("json"):
        return {"text": json.dumps(projection, indent=2)}
    if not subject or data.get("list"):
        return projection
    if (found := find_in_projection(projection, subject)) is not None:
        return found
    if subject in json.dumps(case):
        return {"id": subject, "note": "nothing recorded beyond what the projection shows"}
    raise click.ClickException(f"no subject {subject}")


def rpc(kind: str, subject: str, **data: Any) -> Any:
    if kind == "change.reported" and "repo" not in (find_in_projection(case_file().get("projection") or {}, subject) or {}):
        raise click.ClickException(f"{subject} can only be reported by a task's run")
    log_call(VERB, ["ccu", *ARGS])
    if kind == "show":
        return shown(subject, data)
    if kind == "log":
        return {"events": []}
    if kind == "drive.check":
        return {"text": f"ok: {len(data['drive'].get('items', ()))} items"}
    n = next_seq()
    if kind in REPLIES:
        key, prefix = REPLIES[kind]
        return {key: f"{prefix}-{n}"}
    return {"seq": n}


cli.rpc = rpc
try:
    cli.main.main(args=ARGS, prog_name="ccu", standalone_mode=False)
except click.ClickException as error:
    log_call(f"{VERB} rejected", ["ccu-rejected", *ARGS])
    error.show()
    raise SystemExit(error.exit_code) from error
