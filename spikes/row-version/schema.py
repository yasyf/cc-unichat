from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

# Import Subject-defining modules so cc_unichat.log.kinds() sees the real subject hierarchy.
from cc_unichat import changes, context, curate, intake, log, meta, model, pages, spend  # noqa: F401
from cc_unichat.log import StateError
from cc_unichat.model import Stall, Subject, Wait

BEHIND_KIND = "Task"

ROW_VERSION_DDL = """
create table if not exists subjects (
    id text primary key,
    kind text not null,
    open integer not null,
    row_version integer not null default 1,
    data text not null
);
create table if not exists state (
    key text primary key,
    value text not null
);
"""

ROW_VERSION_INDEXES = """
create index if not exists idx_subjects_open on subjects(open) where open = 1;
create index if not exists idx_subjects_kind_ver on subjects(kind, row_version);
"""


def make_migrated_task() -> type[Any]:
    """Return a Task v2 dataclass matching cc_unichat.model.Task with migrated rank and group."""

    @dataclass(frozen=True, kw_only=True)
    class Task:
        id: str
        wait: Wait | None
        title: str | None = None
        title_digest: str | None = None
        ask: str
        lane: str
        brief: str
        needs: Mapping[str, Any] = field(default_factory=dict)
        group: tuple[str, ...] = ()
        rank: str = "2"
        role: str = "builder"
        repo: str | None = None
        effort: str | None = None
        outcome: str | None = None
        why: str | None = None
        advances: str = ""
        pick: str = ""
        after: tuple[str, ...] = ()
        priority: int = 0

        def __post_init__(self) -> None:
            if self.wait is not None and not self.wait:
                raise Stall(self.id)

        @property
        def open(self) -> bool:
            return self.wait is not None

    return Task


MIGRATED_TASK = make_migrated_task()


def convert_rank(v: Any) -> str:
    if type(v) is not int:
        raise TypeError(f"expected int, got {type(v).__name__}")
    return f"r{v}"


def convert_group(v: Any) -> tuple[str, ...]:
    if v is None:
        return ()
    if not isinstance(v, str):
        raise TypeError(f"expected str, got {type(v).__name__}")
    return (v,)


def v1_table() -> dict[str, type[Subject]]:
    return log.kinds()


def v2_table() -> dict[str, type[Any]]:
    return log.kinds() | {BEHIND_KIND: MIGRATED_TASK}


@contextmanager
def install_migrators(*, omit: tuple[tuple[str, str], ...] = ()) -> Iterator[None]:
    """Install real cc_unichat.log.MIGRATE converters and restore prior state on exit."""
    before = dict(log.MIGRATE)
    hooks = {
        (BEHIND_KIND, "rank"): convert_rank,
        (BEHIND_KIND, "group"): convert_group,
    }
    try:
        log.MIGRATE.clear()
        for key, fn in hooks.items():
            if key not in omit:
                log.MIGRATE[key] = fn
        yield
    finally:
        log.MIGRATE.clear()
        log.MIGRATE.update(before)


@dataclass(frozen=True)
class MigrationPlan:
    seq: int
    defects: dict[str, int]
    current_schema: dict[str, dict[str, str]]
    target_versions: dict[str, int]
    schema_history: dict[str, dict[str, dict[str, str]]]
    moved_by_kind_ver: dict[tuple[str, int], set[str]]
    behind_kinds: set[str]


def diff_fields(kind: str, saved_fields: Mapping[str, str], current_fields: Mapping[str, str]) -> set[str]:
    """Match cc_unichat.log.load_state field-diff and log.MIGRATE validation semantics."""
    moved: set[str] = set()
    for fname, old_type in saved_fields.items():
        if fname in current_fields and current_fields[fname] != old_type:
            if (kind, fname) not in log.MIGRATE:
                raise StateError(
                    f"saved state cannot load {kind}.{fname}: "
                    f"type changed from {old_type!r} to {current_fields[fname]!r}"
                )
            moved.add(fname)
    return moved


def load_plan(db: sqlite3.Connection, table: Mapping[str, type[Any]]) -> MigrationPlan:
    """Read state metadata and compute per-(kind, row_version) moved field sets, failing fast if unmigratable."""
    state_meta = dict(
        db.execute(
            "select key, value from state where key in ('seq', 'defects', 'schema', 'kind_versions', 'schema_history')"
        )
    )
    if "seq" not in state_meta or "schema" not in state_meta:
        raise StateError("saved state metadata missing seq or schema")
    try:
        seq = json.loads(state_meta["seq"])
        defects = json.loads(state_meta.get("defects", "{}"))
        saved = json.loads(state_meta["schema"])
        saved_versions = json.loads(state_meta.get("kind_versions", "{}"))
        saved_history = json.loads(state_meta.get("schema_history", "{}"))
        if (
            type(seq) is not int
            or not isinstance(defects, dict)
            or not isinstance(saved, dict)
            or not isinstance(saved_versions, dict)
            or not isinstance(saved_history, dict)
        ):
            raise ValueError("invalid metadata types")
    except ValueError as e:
        raise StateError(f"saved state metadata invalid: {e}") from e

    current = log.schema(table)
    target_versions: dict[str, int] = {}
    history: dict[str, dict[str, dict[str, str]]] = {}
    moved_by_kind_ver: dict[tuple[str, int], set[str]] = {}
    behind_kinds: set[str] = set()

    for kind, cur_fields in current.items():
        ver = int(saved_versions.get(kind, 1))
        k_hist: dict[str, dict[str, str]] = {
            str(v): dict(fs) for v, fs in saved_history.get(kind, {}).items() if isinstance(fs, dict)
        }
        if str(ver) not in k_hist and isinstance(saved.get(kind), dict):
            k_hist[str(ver)] = dict(saved[kind])

        latest_saved = k_hist.get(str(ver), saved.get(kind, {}))
        if not isinstance(latest_saved, dict):
            raise StateError(f"saved state schema for {kind} invalid")

        latest_moved = diff_fields(kind, latest_saved, cur_fields)
        if latest_moved:
            new_ver = ver + 1
            k_hist[str(new_ver)] = dict(cur_fields)
            target_versions[kind] = new_ver
            behind_kinds.add(kind)
        else:
            target_versions[kind] = ver
            if str(ver) not in k_hist:
                k_hist[str(ver)] = dict(cur_fields)

        for v_str, old_fields in k_hist.items():
            v_int = int(v_str)
            if v_int < target_versions[kind]:
                m = diff_fields(kind, old_fields, cur_fields)
                if m:
                    moved_by_kind_ver[(kind, v_int)] = m
                    behind_kinds.add(kind)

        history[kind] = k_hist

    return MigrationPlan(
        seq=seq,
        defects=defects,
        current_schema=current,
        target_versions=target_versions,
        schema_history=history,
        moved_by_kind_ver=moved_by_kind_ver,
        behind_kinds=behind_kinds,
    )


def write_meta(db: sqlite3.Connection, plan: MigrationPlan, *, finalized: bool) -> None:
    """Persist schema/version metadata; when finalized, prune historical schemas and commit current schema."""
    if finalized:
        hist = {k: {str(v): plan.current_schema[k]} for k, v in plan.target_versions.items()}
        schema_val = plan.current_schema
    else:
        hist = plan.schema_history
        # Keep schema at the oldest active version until all rows drain, while recording target versions/history.
        schema_val = {
            k: plan.schema_history[k].get(
                str(min(int(v) for v in plan.schema_history[k])),
                plan.current_schema[k],
            )
            for k in plan.current_schema
        }
    rows = [
        ("schema", json.dumps(schema_val, sort_keys=True)),
        ("kind_versions", json.dumps(plan.target_versions, sort_keys=True)),
        ("schema_history", json.dumps(hist, sort_keys=True)),
    ]
    db.executemany(
        "insert into state values(?,?) on conflict(key) do update set value=excluded.value",
        rows,
    )
