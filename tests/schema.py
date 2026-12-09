from __future__ import annotations

import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from cc_unichat import log
from cc_unichat.model import Subject

PATH = Path(__file__).parent / "schema.json"
Schema = dict[str, dict[str, dict[str, Any]]]


def has_default(field: dataclasses.Field[Any]) -> bool:
    return field.default is not dataclasses.MISSING or field.default_factory is not dataclasses.MISSING


def current(table: Mapping[str, type[Subject]] | None = None) -> Schema:
    return {
        name: {
            f.name: {"type": str(f.type), "default": has_default(f)}
            for f in sorted((f for f in dataclasses.fields(cls) if f.init), key=lambda f: f.name)
        }
        for name, cls in sorted((table or log.kinds()).items())
    }


def check(recorded: Mapping[str, Mapping[str, Mapping[str, Any]]], live: Schema) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    added: list[str] = []
    for cls, fields in sorted(recorded.items()):
        if cls not in live:
            errors.append(f"{cls}: subject class removed or renamed")
            continue
        cur = live[cls]
        for name, spec in sorted(fields.items()):
            if name not in cur:
                continue
            if cur[name]["type"] != spec["type"] and (cls, name) not in log.MIGRATE:
                errors.append(f"{cls}.{name}: type changed from {spec['type']!r} to {cur[name]['type']!r}")
            elif spec["default"] and not cur[name]["default"]:
                errors.append(f"{cls}.{name}: default removed")
        for name, spec in sorted(cur.items()):
            if name in fields:
                continue
            if not spec["default"]:
                errors.append(f"{cls}.{name}: new field has no default ({spec['type']})")
            else:
                added.append(f"{cls}.{name}")
    for cls in sorted(live.keys() - recorded.keys()):
        added.append(cls)
    return errors, added


def merge(recorded: Mapping[str, Mapping[str, Mapping[str, Any]]], live: Schema) -> Schema:
    out: Schema = {}
    for cls in sorted(recorded.keys() | live.keys()):
        old, new = recorded.get(cls, {}), live.get(cls, {})
        out[cls] = {
            name: dict(new[name])
            if name not in old or (name in new and (cls, name) in log.MIGRATE)
            else (dict(old[name]) | {"default": True} if new.get(name, {}).get("default") else dict(old[name]))
            for name in sorted(old.keys() | new.keys())
        }
    return out


def refresh(path: Path = PATH, table: Mapping[str, type[Subject]] | None = None) -> Schema:
    recorded = json.loads(path.read_text()) if path.exists() else {}
    live = current(table)
    if errors := check(recorded, live)[0]:
        raise ValueError("refusing to refresh tests/schema.json with breaking changes:\n" + "\n".join(errors))
    merged = merge(recorded, live)
    path.write_text(json.dumps(merged, indent=2, sort_keys=True) + "\n")
    return merged


if __name__ == "__main__":
    refresh()
