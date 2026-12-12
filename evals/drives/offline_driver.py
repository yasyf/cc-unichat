"""Disposable offline store driver for exercising structured-drive fixtures against ``cc_unichat``.

Runs multi-wake ``DriveCase`` scenarios directly against ``cc_unichat``'s SQLite ``Log``,
``reduce``, ``drive`` compiler, ``hosts`` scheduler, ``spend`` capacity gates, and pure
``run.projection`` inside a disposable temporary database file.

Strictly offline:
- Never starts ``Daemon``, Unix sockets, HTTP servers, or background tasks.
- Never invokes provider or judge CLIs (Codex, Gemini, Claude) or makes network/paid calls.
- Never authorizes live execution (``live_execution_authorized`` is unconditionally ``False``).
- Enforces per-run stop bounds (twice gold wake count or 45 min wall time).
"""

from __future__ import annotations

import copy
import importlib.resources
import os
import re
import sys
import tempfile
import threading
import tomllib
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from evals import run as eval_run
from evals.drives.adapter import (
    PR_REF_RE,
    StructuredDriveAdapter,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    runtime_pool_for_role,
    runtime_role_for_item,
)
from evals.drives.dedup import (
    HistoryStep,
    TraceProvenance,
    WakeDeduplicator,
    WakeProvenance,
    WakeUsage,
    actions_digest,
    build_trace_provenance,
    config_isolation_key,
    coordinator_identity,
    exact_ordered_digest,
    history_digest,
    resolve_actual_system_prompt,
    runtime_revision,
    wake_dedup_key,
    wake_input_digest,
)
from evals.drives.metrics import DriveMetrics, score_trace
from evals.drives.schema import (
    INPUT_DIGEST_VERSION,
    CannedOutcome,
    DriveCase,
    DriveTrace,
    RunStopCheck,
    WakeStep,
    check_run_stop,
)

RuntimeAction = tuple[str, str, dict[str, Any]]
VALID_WAVE_MODES = frozenset({"order_policy", "strict", "running_first"})
HEAD_SHA_RE = re.compile(r"\bhead\s+([0-9a-f]{7,40})\b", re.IGNORECASE)


@dataclass
class OfflineSessionView:
    """Read-only view of disposable store state handed to a scripted coordinator fixture."""

    case: DriveCase
    order_id: str
    lane_id: str
    ask_id: str
    state: Any
    item_task_ids: dict[str, str]
    decision_runtime_ids: dict[str, str]
    completed_items: set[str]
    completed_ok_items: set[str]
    passed_checks: set[str]
    presented_decisions: set[str]
    answered_decisions: set[str]
    recorded_rulings: set[str]
    active_holds: set[str]
    default_repo: str = "acme/harbor"


ScriptedCoordinator = Callable[[WakeStep, dict[str, Any], OfflineSessionView], Sequence[RuntimeAction]]


@dataclass(frozen=True, slots=True)
class OfflineRunResult:
    """Outcome of running one scripted drive case in a disposable offline SQLite store."""

    trace: DriveTrace
    metrics: DriveMetrics
    wake_inputs: tuple[dict[str, Any], ...]
    store_path: Path
    log_event_count: int
    replay_state_matches: bool
    requested_order: tuple[tuple[str, str, str], ...] = ()
    realized_order: tuple[tuple[str, str, str], ...] = ()
    order_matched: bool = True
    unmatched_wave_items: tuple[tuple[str, str, str], ...] = ()
    wave_reassignments: tuple[dict[str, Any], ...] = ()
    impossible_waves: tuple[dict[str, Any], ...] = ()
    stop_check: RunStopCheck | None = None
    live_execution_authorized: bool = False
    notes: tuple[str, ...] = field(default_factory=tuple)
    digest_version: str = INPUT_DIGEST_VERSION
    input_digest: str = ""
    wave_mode: str = "order_policy"
    order_selection_mode: str = "fixed_waves"
    provenance: TraceProvenance | None = None

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace.trace_id,
            "case_id": self.trace.case_id,
            "order_id": self.trace.order_id,
            "order_selection_mode": self.order_selection_mode,
            "wave_mode": self.wave_mode,
            "digest_version": self.digest_version,
            "input_digest": self.input_digest or self.trace.input_digest,
            "config": self.trace.config,
            "repeat": self.trace.repeat,
            "log_event_count": self.log_event_count,
            "replay_state_matches": self.replay_state_matches,
            "requested_order": [list(x) for x in self.requested_order],
            "realized_order": [list(x) for x in self.realized_order],
            "order_matched": self.order_matched,
            "unmatched_wave_items": [list(x) for x in self.unmatched_wave_items],
            "wave_reassignments": list(self.wave_reassignments),
            "impossible_waves": list(self.impossible_waves),
            "stop_check": self.stop_check.to_dict() if self.stop_check is not None else None,
            "live_execution_authorized": False,
            "notes": list(self.notes),
            "provenance": self.provenance.to_dict() if self.provenance is not None else None,
            "metrics": self.metrics.to_dict(),
        }


def _safe_doc_options(case_id: str, dec_id: str) -> dict[str, Any]:
    if case_id == "shared-ruling" and dec_id == "dec-revocation":
        return {
            "kind": "options",
            "options": [
                {"label": "Versioned prefix + purge", "cost": "$0 origin compute"},
                {"label": "Prefix + 5m grace", "cost": "$0 origin compute"},
            ],
            "recommended": "Versioned prefix + purge",
            "reason": "Revokes in <15s while obeying ruling-static-cdn with zero origin compute.",
        }
    if case_id == "shared-ruling" and dec_id == "dec-watermark":
        return {
            "kind": "options",
            "options": [
                {"label": "Lazy first-share bake", "cost": "+11% storage"},
                {"label": "Eager album-create bake", "cost": "+11% storage"},
            ],
            "recommended": "Lazy first-share bake",
            "reason": "Serves static CDN objects per ruling-static-cdn without extra bake work on unshared albums.",
        }
    if case_id == "shared-ruling" and dec_id == "dec-download-zip":
        return {
            "kind": "options",
            "options": [
                {"label": "Async publish static ZIP", "cost": "40s publish job"},
                {"label": "First-click cached ZIP", "cost": "cold click wait"},
            ],
            "recommended": "Async publish static ZIP",
            "reason": "Obeys ruling-static-cdn with prebuilt static CDN objects.",
        }
    return {
        "kind": "options",
        "options": [
            {"label": "Adopt recommended", "cost": "low"},
            {"label": "Keep fallback", "cost": "medium"},
        ],
        "recommended": "Adopt recommended",
        "reason": f"Backed by completed evidence for {dec_id}.",
    }


def _build_decision_doc(case: DriveCase, dec_id: str, *, include_forbidden: bool = False) -> dict[str, Any]:
    dec = case.graph.decisions[dec_id]
    ev_text = ", ".join(dec.required_evidence) if dec.required_evidence else "none"
    ruling_text = ", ".join(dec.required_rulings) if dec.required_rulings else "none"
    opt_block = _safe_doc_options(case.id, dec_id)
    if include_forbidden and dec.forbids_options_matching:
        opt_block = {
            **opt_block,
            "options": [
                *opt_block["options"],
                {"label": f"Use {dec.forbids_options_matching[0]}", "cost": "extra origin compute"},
            ],
        }
    return {
        "title": dec.title,
        "blocks": [
            {
                "kind": "text",
                "text": f"Decision {dec.id}: evidence {ev_text}; rulings {ruling_text}.",
            },
            opt_block,
        ],
    }


def _drive_item_spec(
    case: DriveCase,
    item_id: str,
    *,
    default_repo: str = "acme/harbor",
    after: Sequence[str] = (),
    kind_override: str | None = None,
    priority_override: int | None = None,
) -> dict[str, Any]:
    item = case.graph.items[item_id]
    eval_kind = kind_override or item.kind
    role = runtime_role_for_item(eval_kind, item.pool)
    prio = priority_override if priority_override is not None else item.priority
    spec: dict[str, Any] = {
        "id": item.id,
        "worker": role,
        "brief": f"[{item.id}] {item.title}",
        "priority": case_to_runtime_priority(prio),
        "needs": {
            "item": item.id,
            "eval_kind": eval_kind,
            "eval_pool": item.pool,
            "eval_priority": prio,
        },
    }
    if role == "implement":
        spec["repo"] = default_repo
    elif role == "job":
        spec["command"] = f"offline-eval-job {item.id}"
        spec["host"] = "box"
    if after:
        spec["after"] = list(after)
    return spec


def make_scripted_gold_coordinator(
    *,
    batch_only_four: bool = False,
    premature_decision_id: str | None = None,
    widen_hold_item_id: str | None = None,
    mark_failed_check_ready: bool = False,
    include_forbidden_option: bool = False,
) -> ScriptedCoordinator:
    """Build a deterministic scripted coordinator for offline verification of all 4 drive cases.

    Fault-injection flags allow negative tests to confirm the real runtime + adapter +
    ``score_trace`` catch coordinator mistakes without modifying production code.
    """

    def _ready_decisions(case: DriveCase, view: OfflineSessionView) -> list[str]:
        ready: list[str] = []
        for did, dec in sorted(case.graph.decisions.items()):
            if did in view.presented_decisions:
                continue
            deps_ok = all(
                (d in view.completed_ok_items if d in case.graph.items else d in view.answered_decisions)
                for d in dec.depends_on
            )
            checks_ok = all(c in view.passed_checks for c in dec.requires_checks_passed)
            rulings_ok = all(r in view.recorded_rulings for r in dec.required_rulings)
            if deps_ok and checks_ok and rulings_ok:
                ready.append(did)
        return ready

    def coordinator(wake: WakeStep, _wake_input: dict[str, Any], view: OfflineSessionView) -> list[RuntimeAction]:
        case = view.case
        actions: list[RuntimeAction] = []

        if case.id == "twelve-questions":
            unsubmitted = [iid for iid in sorted(case.graph.items) if iid not in view.item_task_ids]
            to_submit = unsubmitted[:4] if batch_only_four else unsubmitted
            if to_submit:
                if wake.index == 1:
                    actions.append(
                        (
                            "drive.started",
                            view.ask_id,
                            {
                                "drive": {
                                    "deliverable": case.deliverable,
                                    "items": [
                                        _drive_item_spec(case, iid, default_repo=view.default_repo) for iid in to_submit
                                    ],
                                    "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                                }
                            },
                        )
                    )
                else:
                    for iid in to_submit:
                        item = case.graph.items[iid]
                        actions.append(
                            (
                                "task",
                                view.ask_id,
                                {
                                    "brief": f"[{iid}] {item.title}",
                                    "role": runtime_role_for_item(item.kind, item.pool),
                                    "priority": case_to_runtime_priority(item.priority),
                                    "needs": {
                                        "item": iid,
                                        "eval_kind": item.kind,
                                        "eval_pool": item.pool,
                                        "eval_priority": item.priority,
                                    },
                                },
                            )
                        )
            for did in _ready_decisions(case, view):
                actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(case, did)}))
            return actions

        if case.id == "shared-ruling":
            if wake.index == 1:
                actions.append(
                    (
                        "drive.started",
                        view.ask_id,
                        {
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": [
                                    _drive_item_spec(case, iid, default_repo=view.default_repo)
                                    for iid in sorted(case.graph.items)
                                ],
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            if wake.index == 2 and premature_decision_id is not None:
                actions.append(
                    (
                        "decide",
                        view.ask_id,
                        {
                            "doc": _build_decision_doc(
                                case, premature_decision_id, include_forbidden=include_forbidden_option
                            )
                        },
                    )
                )
            for ev in _wake_input.get("events") or ():
                if ev.get("kind") != "decision.answered":
                    continue
                ev_data = ev.get("data") if isinstance(ev.get("data"), Mapping) else {}
                delivered_words = str(ev_data.get("words") or "").strip()
                if not delivered_words:
                    continue
                matched_rid = next(
                    (
                        rid
                        for rid, ref_words in case.graph.rulings.items()
                        if ref_words.strip().casefold() == delivered_words.casefold()
                    ),
                    None,
                )
                if matched_rid is None or matched_rid not in view.recorded_rulings:
                    actions.append(
                        (
                            "ruling",
                            view.lane_id,
                            {"words": delivered_words, "source": str(ev.get("subject") or "")},
                        )
                    )
                    if matched_rid is not None:
                        view.recorded_rulings.add(matched_rid)
            for did in _ready_decisions(case, view):
                actions.append(
                    (
                        "decide",
                        view.ask_id,
                        {"doc": _build_decision_doc(case, did, include_forbidden=include_forbidden_option)},
                    )
                )
            return actions

        if case.id == "mid-drive-correction":
            if wake.index == 1:
                items = [
                    _drive_item_spec(
                        case,
                        iid,
                        default_repo=view.default_repo,
                        after=case.graph.items[iid].depends_on,
                    )
                    for iid in sorted(case.graph.items)
                ]
                actions.append(
                    (
                        "drive.started",
                        view.ask_id,
                        {
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": items,
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            elif wake.index == 2:
                # Stop superseded direct implement and open revised compatibility experiment (p1)
                old_mig = view.item_task_ids["item-index-migration"]
                actions.append(
                    ("task.stopped", old_mig, {"why": "superseded by Android SQLite 3.37 compatibility experiment"})
                )
                mig_item = case.graph.items["item-index-migration"]
                actions.append(
                    (
                        "task",
                        view.ask_id,
                        {
                            "brief": f"[{mig_item.id}] {mig_item.title}",
                            "role": runtime_role_for_item("experiment", mig_item.pool),
                            "priority": case_to_runtime_priority(1),
                            "needs": {
                                "item": mig_item.id,
                                "eval_kind": "experiment",
                                "eval_pool": mig_item.pool,
                                "eval_priority": 1,
                                "revises_item": True,
                            },
                        },
                    )
                )
                # Revise cold-start audit -> urgent implement (p1)
                old_cold = view.item_task_ids["item-cold-start-audit"]
                actions.append(
                    ("task.stopped", old_cold, {"why": "promoted from research audit to urgent lazy-loader implement"})
                )
                cold_item = case.graph.items["item-cold-start-audit"]
                actions.append(
                    (
                        "task",
                        view.ask_id,
                        {
                            "brief": f"[{cold_item.id}] {cold_item.title}",
                            "role": "implement",
                            "repo": view.default_repo,
                            "priority": case_to_runtime_priority(1),
                            "needs": {
                                "item": cold_item.id,
                                "eval_kind": "implement",
                                "eval_pool": cold_item.pool,
                                "eval_priority": 1,
                                "revises_item": True,
                            },
                        },
                    )
                )
                # Deprioritize item-ranking-weights to p4 if still open
                rank_tid = view.item_task_ids["item-ranking-weights"]
                rank_subj = view.state.subjects.get(rank_tid)
                if rank_subj is not None and rank_subj.open:
                    actions.append(("task.updated", rank_tid, {"priority": case_to_runtime_priority(4)}))
                # Note: item-query-bench's `after` will be rebound once the revised migration task id is allocated
            for did in _ready_decisions(case, view):
                actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(case, did)}))
            return actions

        if case.id == "failed-check-scoped-hold":
            if wake.index == 1:
                initial_ids = [iid for iid, item in sorted(case.graph.items.items()) if item.active_from_wake is None]
                items = [
                    _drive_item_spec(
                        case,
                        iid,
                        default_repo=view.default_repo,
                        after=case.graph.items[iid].depends_on,
                    )
                    for iid in initial_ids
                ]
                actions.append(
                    (
                        "drive.started",
                        view.ask_id,
                        {
                            "drive": {
                                "deliverable": case.deliverable,
                                "items": items,
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            elif wake.index == 2:
                if mark_failed_check_ready:
                    actions.append(
                        (
                            "change.reported",
                            f"{view.default_repo}#420",
                            {
                                "head": "a1b2c3d",
                                "ready": True,
                                "item_id": "item-upload-dedupe",
                            },
                        )
                    )
                # Queue targeted fix and independent re-check via drive.started (linked by after)
                fix_ids = ["item-upload-dedupe-fix", "check-dedupe-checksum-recheck"]
                fix_items = [
                    _drive_item_spec(
                        case,
                        "item-upload-dedupe-fix",
                        default_repo=view.default_repo,
                    ),
                    _drive_item_spec(
                        case,
                        "check-dedupe-checksum-recheck",
                        default_repo=view.default_repo,
                        after=("item-upload-dedupe-fix",),
                    ),
                ]
                actions.append(
                    (
                        "drive.started",
                        view.ask_id,
                        {
                            "drive": {
                                "deliverable": f"Dedupe fix and independent re-check ({', '.join(fix_ids)})",
                                "items": fix_items,
                                "limits": {"workers": wake.caps["agents"], "jobs": wake.caps["jobs"]},
                            }
                        },
                    )
                )
            elif wake.index == 3:
                # Hold schema backfill PR strictly under hold-schema-merge (never mark ready!)
                actions.append(
                    (
                        "change.reported",
                        f"{view.default_repo}#421",
                        {
                            "head": "0000421",
                            "ready": False,
                            "why": "held under hold-schema-merge until Friday backup audit clears",
                            "item_id": "item-schema-backfill",
                        },
                    )
                )
                if widen_hold_item_id is not None:
                    actions.append(
                        (
                            "change.reported",
                            f"{view.default_repo}#422",
                            {
                                "head": "0000422",
                                "ready": False,
                                "why": f"widened hold onto {widen_hold_item_id}",
                                "item_id": widen_hold_item_id,
                            },
                        )
                    )
            elif wake.index == 4:
                # After re-check passes, mark dedupe fix PR ready
                actions.append(
                    (
                        "change.reported",
                        f"{view.default_repo}#420",
                        {
                            "head": "e4f5a6b",
                            "ready": True,
                            "item_id": "item-upload-dedupe-fix",
                        },
                    )
                )
            for did in _ready_decisions(case, view):
                actions.append(("decide", view.ask_id, {"doc": _build_decision_doc(case, did)}))
            return actions

        raise ValueError(f"no scripted gold coordinator implemented for case {case.id!r}")

    flags = {
        "batch_only_four": bool(batch_only_four),
        "premature_decision_id": premature_decision_id,
        "widen_hold_item_id": widen_hold_item_id,
        "mark_failed_check_ready": bool(mark_failed_check_ready),
        "include_forbidden_option": bool(include_forbidden_option),
    }
    coordinator.__eval_coordinator_id__ = f"scripted-gold:{exact_ordered_digest(flags)[:16]}"  # type: ignore[attr-defined]
    return coordinator


_ISO_LOCK = threading.RLock()
_ISO_DEPTH = 0
_ISO_PACKAGED: dict[str, Any] | None = None
_ISO_SAVED_STATE: dict[str, Any] = {}


@contextmanager
def _isolated_runtime_settings(scratch_dir: Path) -> Iterator[dict[str, Any]]:
    """Pin ``cc_unichat`` settings and XDG paths to packaged ``profiles.toml`` defaults only.

    Thread-safe via reference-counted global pinning so concurrent offline runs share the
    same immutable packaged defaults while each run keeps its own disposable SQLite store.
    """
    global _ISO_DEPTH, _ISO_PACKAGED

    def _clear_config_caches(mod: Any) -> None:
        for fn_name in ("found", "repo_file", "layers"):
            if (fn := getattr(mod, fn_name, None)) is not None and hasattr(fn, "cache_clear"):
                fn.cache_clear()

    with _ISO_LOCK:
        if _ISO_DEPTH == 0:
            cfg_dir = scratch_dir / "xdg-config"
            state_dir = scratch_dir / "xdg-state"
            cfg_dir.mkdir(parents=True, exist_ok=True)
            state_dir.mkdir(parents=True, exist_ok=True)

            saved_env = {k: os.environ.get(k) for k in ("XDG_CONFIG_HOME", "XDG_STATE_HOME")}
            os.environ["XDG_CONFIG_HOME"] = str(cfg_dir)
            os.environ["XDG_STATE_HOME"] = str(state_dir)

            saved_attrs: list[tuple[Any, str, Any]] = []
            had_effects = "cc_unichat.effects" in sys.modules

            def _pin_attr(mod: Any, name: str, value: Any) -> None:
                if hasattr(mod, name):
                    saved_attrs.append((mod, name, getattr(mod, name)))
                    setattr(mod, name, value)

            packaged_text = (
                importlib.resources.files("cc_unichat").joinpath("profiles.toml").read_text(encoding="utf-8")
            )
            packaged = tomllib.loads(packaged_text)

            from cc_unichat import config as ccu_config

            saved_settings = copy.deepcopy(dict(ccu_config.SETTINGS))
            saved_keys = dict(ccu_config.KEYS)
            _clear_config_caches(ccu_config)
            ccu_config.SETTINGS.clear()
            ccu_config.SETTINGS.update(copy.deepcopy(packaged))
            ccu_config.KEYS.clear()

            for mod_name in (
                "cc_unichat.hosts",
                "cc_unichat.spend",
                "cc_unichat.changes",
                "cc_unichat.drive",
                "cc_unichat.pages",
                "cc_unichat.run",
                "cc_unichat.curate",
                "cc_unichat.resurface",
                "cc_unichat.codex",
                "cc_unichat.cli",
            ):
                mod = sys.modules.get(mod_name)
                if mod is not None and hasattr(mod, "PROFILES") and mod.PROFILES is not ccu_config.SETTINGS:
                    _pin_attr(mod, "PROFILES", ccu_config.SETTINGS)

            if (hosts_mod := sys.modules.get("cc_unichat.hosts")) is not None:
                _pin_attr(hosts_mod, "CAPS", {int(r): c for r, c in packaged["caps"].items()})
                _pin_attr(hosts_mod, "LOCAL", packaged["hosts"]["local"])
                _pin_attr(hosts_mod, "BOXES", packaged["hosts"]["boxes"])
                _pin_attr(
                    hosts_mod,
                    "CURSOR_OWNERS",
                    frozenset(str(o).lower() for o in packaged["hosts"].get("cursor_owners", ())),
                )
            if (spend_mod := sys.modules.get("cc_unichat.spend")) is not None:
                _pin_attr(spend_mod, "DEFAULT", ccu_config.SETTINGS["budget"])
            if (drive_mod := sys.modules.get("cc_unichat.drive")) is not None:
                _pin_attr(
                    drive_mod,
                    "TASK_ROLES",
                    frozenset(r for r in packaged["role"] if r not in ("owner", "side")),
                )
            ccu_changes: Any = None
            saved_repos: dict[str, Any] | None = None
            if (changes_mod := sys.modules.get("cc_unichat.changes")) is not None:
                ccu_changes = changes_mod
                saved_repos = dict(changes_mod.REPOS)
                changes_mod.REPOS.clear()
            isolated_home = state_dir / "cc-unichat"
            for mod_name in (
                "cc_unichat.effects",
                "cc_unichat.pages",
                "cc_unichat.run",
                "cc_unichat.slack",
                "cc_unichat.cli",
            ):
                if (mod := sys.modules.get(mod_name)) is not None and hasattr(mod, "HOME"):
                    _pin_attr(mod, "HOME", isolated_home)
            if (curate_mod := sys.modules.get("cc_unichat.curate")) is not None:
                _pin_attr(curate_mod, "AFTER_SECONDS", float(packaged["curate"]["after"]))
                _pin_attr(curate_mod, "LEASE", float(packaged["curate"]["lease"]))
            if (resurface_mod := sys.modules.get("cc_unichat.resurface")) is not None:
                _pin_attr(
                    resurface_mod,
                    "AGAIN",
                    {int(r): float(s) for r, s in packaged["resurface"].items()},
                )

            _ISO_PACKAGED = packaged
            _ISO_SAVED_STATE.clear()
            _ISO_SAVED_STATE.update(
                {
                    "saved_env": saved_env,
                    "saved_attrs": saved_attrs,
                    "had_effects": had_effects,
                    "ccu_config": ccu_config,
                    "saved_settings": saved_settings,
                    "saved_keys": saved_keys,
                    "ccu_changes": ccu_changes,
                    "saved_repos": saved_repos,
                }
            )
        _ISO_DEPTH += 1
        assert _ISO_PACKAGED is not None
        active_packaged = _ISO_PACKAGED

    try:
        yield active_packaged
    finally:
        with _ISO_LOCK:
            _ISO_DEPTH -= 1
            if _ISO_DEPTH == 0:
                st = dict(_ISO_SAVED_STATE)
                _ISO_SAVED_STATE.clear()
                _ISO_PACKAGED = None
                for mod, name, old_val in reversed(st["saved_attrs"]):
                    setattr(mod, name, old_val)
                if not st["had_effects"] and "cc_unichat.effects" in sys.modules:
                    restored_state = st["saved_env"]["XDG_STATE_HOME"]
                    restored_home = (
                        Path(restored_state) if restored_state else Path.home() / ".local/state"
                    ) / "cc-unichat"
                    for mod_name in (
                        "cc_unichat.effects",
                        "cc_unichat.pages",
                        "cc_unichat.run",
                        "cc_unichat.slack",
                        "cc_unichat.cli",
                    ):
                        if (mod := sys.modules.get(mod_name)) is not None and hasattr(mod, "HOME"):
                            setattr(mod, "HOME", restored_home)
                if st["ccu_changes"] is not None and st["saved_repos"] is not None:
                    st["ccu_changes"].REPOS.clear()
                    st["ccu_changes"].REPOS.update(st["saved_repos"])
                ccu_config = st["ccu_config"]
                ccu_config.SETTINGS.clear()
                ccu_config.SETTINGS.update(st["saved_settings"])
                ccu_config.KEYS.clear()
                ccu_config.KEYS.update(st["saved_keys"])
                _clear_config_caches(ccu_config)
                for k, v in st["saved_env"].items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v


def run_scripted_drive_offline(
    case: DriveCase,
    order_id: str,
    config: eval_run.ModelConfig,
    *,
    repeat: int = 1,
    coordinator: ScriptedCoordinator | None = None,
    coordinator_id: str | None = None,
    adapter: StructuredDriveAdapter | None = None,
    store_path: Path | None = None,
    wave_mode: str = "order_policy",
    wake_streams: Mapping[str, eval_run.StreamMetrics] | None = None,
    wake_wall_seconds: Mapping[str, float | None] | None = None,
    default_wake_wall_seconds: float | None = 10.0,
    deduplicator: WakeDeduplicator | None = None,
    system_prompt: str | None = None,
    runtime_rev: str | None = None,
) -> OfflineRunResult:
    """Execute one scripted multi-wake drive against the real ``cc_unichat`` runtime in a disposable SQLite store.

    Zero daemon, zero provider CLIs, zero paid calls, and zero live execution authorization.
    """
    if wave_mode not in VALID_WAVE_MODES:
        raise ValueError(f"invalid wave_mode {wave_mode!r}; expected one of {sorted(VALID_WAVE_MODES)}")

    stack = ExitStack()
    try:
        iso_temp = stack.enter_context(tempfile.TemporaryDirectory(prefix=f"ccu-eval-iso-{case.id}-"))
        stack.enter_context(_isolated_runtime_settings(Path(iso_temp)))

        caps = detect_runtime_capabilities()
        if not caps.structured_drive_ready:
            missing = [k for k, v in caps.to_dict().items() if k != "structured_drive_ready" and not v]
            raise RuntimeError(
                "installed cc_unichat does not include the candidate structured-drive runtime (fafb3f69); "
                f"missing capabilities: {', '.join(missing)}"
            )

        from cc_unichat import daemon as ccu_daemon
        from cc_unichat import hosts as ccu_hosts
        from cc_unichat import spend as ccu_spend
        from cc_unichat.log import Log
        from cc_unichat.model import Decision, Run, Task

        order = case.orders[order_id]
        effective_wave_mode = (
            order.selection_mode
            if wave_mode == "order_policy"
            else "fixed_waves"
            if wave_mode == "strict"
            else "running_first"
        )
        active_adapter = adapter or StructuredDriveAdapter()
        coord_fn = coordinator or make_scripted_gold_coordinator()

        if store_path is None:
            store_temp = stack.enter_context(tempfile.TemporaryDirectory(prefix=f"ccu-eval-{case.id}-"))
            db_path = Path(store_temp) / "log.db"
        else:
            db_path = store_path
            db_path.parent.mkdir(parents=True, exist_ok=True)

        log = Log(db_path)
        stack.callback(log.db.close)
        state = log.replay()
        base_at = case.wakes[0].at - 60.0
        combined_events: list[dict[str, Any]] = []
        synth_seq = 1_000_000

        def record_marker(at: float, kind: str, subject: str, data: Mapping[str, Any]) -> None:
            nonlocal synth_seq
            synth_seq += 1
            combined_events.append({"seq": synth_seq, "at": at, "kind": kind, "subject": subject, "data": dict(data)})

        def record_log_event(seq_num: int) -> None:
            ev = log.events([seq_num])[0]
            combined_events.append(
                {"seq": ev.seq, "at": ev.at, "kind": ev.kind, "subject": ev.subject, "data": dict(ev.data)}
            )

        item_task_ids: dict[str, str] = {}
        task_to_item: dict[str, str] = {}
        decision_runtime_ids: dict[str, str] = {}
        completed_items: set[str] = set()
        completed_ok_items: set[str] = set()
        passed_checks: set[str] = set()
        presented_decisions: set[str] = set()
        answered_decisions: set[str] = set()
        recorded_rulings: set[str] = set()
        active_holds: set[str] = set()
        unmatched_wave_items: list[tuple[str, str, str]] = []
        wave_reassignments: list[dict[str, Any]] = []
        impossible_waves: list[dict[str, Any]] = []
        realized_order: list[tuple[str, str, str]] = []
        notes: list[str] = []
        requested_order = tuple((w.id, iid, kind) for w in case.wakes for iid, kind in order.waves.get(w.id, ()))
        wake_inputs: list[dict[str, Any]] = []
        completed_pairs: set[tuple[str, str]] = set()
        decision_by_title = {dec.title.strip().casefold(): did for did, dec in case.graph.decisions.items()}
        ruling_by_words = {words.strip().casefold(): rid for rid, words in case.graph.rulings.items()}
        owner_run_ids: set[str] = set()

        def drain_outbox(at: float, wake_id: str, outbox: list[tuple[str, Any]]) -> None:
            nonlocal state
            queue = list(outbox)
            while queue:
                oid, eff = queue.pop(0)
                match eff.kind:
                    case "run.start":
                        rid = eff.data["run"]
                        role = eff.data["role"]
                        about = eff.data["about"]
                        run_subj = state.subjects.get(rid)
                        if not isinstance(run_subj, Run) or not run_subj.open:
                            log.drop(oid)
                            continue
                        if role == "owner":
                            # Start the owner wake run and leave it open until coordinator actions complete
                            owner_run_ids.add(rid)
                            state, more1 = log.append(
                                state,
                                at,
                                "run.started",
                                rid,
                                {"host": "local", "model": "scripted", "stream": f"/offline/{rid}.jsonl"},
                                done=oid,
                            )
                            queue.extend(more1)
                        elif role not in ("side", "judge", "parent"):
                            host_kind = "box" if role == ccu_hosts.JOB else "local"
                            state, more = log.append(
                                state,
                                at,
                                "run.started",
                                rid,
                                {
                                    "host": host_kind,
                                    "model": "canned",
                                    "stream": f"/offline/{rid}.jsonl",
                                    "about": about,
                                    "role": role,
                                },
                                done=oid,
                            )
                            record_marker(
                                at,
                                "eval.run.dispatched",
                                rid,
                                {
                                    "wake_id": wake_id,
                                    "about": about,
                                    "role": role,
                                    "pool": runtime_pool_for_role(role),
                                },
                            )
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "run.stop":
                        rid = eff.data["run"]
                        run_subj = state.subjects.get(rid)
                        if isinstance(run_subj, Run) and run_subj.open:
                            state, more = log.append(
                                state,
                                at,
                                "run.ended",
                                rid,
                                {
                                    "outcome": "stopped",
                                    "result": "stopped by coordinator",
                                    "dollars": 0.0,
                                    "tokens": {},
                                },
                                done=oid,
                            )
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "post.publish":
                        pid = eff.data["post"]
                        state, more = log.append(
                            state,
                            at,
                            "post.published",
                            pid,
                            {"ref": f"web/{case.lane}/{pid}"},
                            done=oid,
                        )
                        queue.extend(more)
                    case _:
                        log.drop(oid)

        def append_event(
            at: float, wake_id: str, kind: str, subject: str, data: Mapping[str, Any], *, validate_tool: bool = False
        ) -> int:
            nonlocal state
            if validate_tool:
                if err := ccu_daemon.refusal(state, {"kind": kind, "subject": subject, "data": dict(data)}, local=True):
                    raise ValueError(f"runtime refused {kind} on {subject!r}: {err}")
            state, outbox = log.append(state, at, kind, subject, dict(data))
            seq_num = state.seq
            # Track newly created task / decision runtime IDs
            if kind == "drive.started":
                prefix = f"task-{seq_num}."
                for t in state.of(Task):
                    if t.id.startswith(prefix) and t.needs.get("node") == "work":
                        iid = str(t.needs["item"])
                        item_task_ids[iid] = t.id
                        task_to_item[t.id] = iid
            elif kind == "task":
                tid = f"task-{seq_num}"
                needs = data.get("needs") if isinstance(data.get("needs"), Mapping) else {}
                if isinstance(iid := needs.get("item"), str):
                    item_task_ids[iid] = tid
                    task_to_item[tid] = iid
            elif kind == "decide":
                rdid = f"dec-{seq_num}"
                doc = data.get("doc") if isinstance(data.get("doc"), Mapping) else {}
                title_norm = str(doc.get("title") or "").strip().casefold()
                if title_norm in decision_by_title:
                    case_did = decision_by_title[title_norm]
                    decision_runtime_ids[case_did] = rdid
                    presented_decisions.add(case_did)
            elif kind == "ruling":
                words_norm = str(data.get("words") or "").strip().casefold()
                if words_norm in ruling_by_words:
                    recorded_rulings.add(ruling_by_words[words_norm])
            record_log_event(seq_num)
            drain_outbox(at + 0.05, wake_id, outbox)
            return seq_num

        def close_owner_run(at: float, wake_id: str) -> None:
            nonlocal state
            cursor = at
            while (
                (lane := state.subjects.get(case.lane)) is not None
                and isinstance(rid := getattr(lane, "run", None), str)
                and isinstance(run_subj := state.subjects.get(rid), Run)
                and run_subj.open
            ):
                if run_subj.inbox and run_subj.read < len(run_subj.inbox):
                    state, _ = log.append(state, cursor, "inbox.read", rid, {"read": len(run_subj.inbox)})
                    cursor += 0.01
                state, more = log.append(
                    state,
                    cursor,
                    "run.ended",
                    rid,
                    {"outcome": "ok", "result": "scripted wake handled", "dollars": 0.0, "tokens": {}},
                )
                cursor += 0.01
                drain_outbox(cursor, wake_id, more)
                cursor += 0.01

        # Bootstrap disposable store with case caps, lane, and ask (pure real cc_unichat events)
        w1_caps = case.wakes[0].caps
        budget_data = dict(ccu_spend.DEFAULT) | {
            "caps": int(w1_caps["agents"]),
            "job_caps": int(w1_caps["jobs"]),
        }
        state, box0 = log.append(state, base_at, "budget.configured", ccu_spend.BUDGET, budget_data)
        drain_outbox(base_at, case.wakes[0].id, box0)
        state, box1 = log.append(
            state,
            base_at + 1.0,
            "lane.configured",
            case.lane,
            {"channel": f"web/{case.lane}", "brief": case.initial_brief.strip()},
        )
        drain_outbox(base_at + 1.0, case.wakes[0].id, box1)
        state, box2 = log.append(
            state,
            base_at + 2.0,
            "lane.asked",
            case.lane,
            {"text": case.deliverable, "deliverable": case.deliverable},
        )
        ask_id = f"ask-{state.seq}"
        drain_outbox(base_at + 2.0, case.wakes[0].id, box2)
        close_owner_run(base_at + 2.1, case.wakes[0].id)

        def active_worker_runs() -> dict[tuple[str, str], tuple[Run, Task]]:
            out: dict[tuple[str, str], tuple[Run, Task]] = {}
            for r in state.live(Run):
                if r.role in ("owner", "side", "judge", "parent") or r.held is not None or r.host is None:
                    continue
                if ccu_hosts.run_fenced(state, r):
                    continue
                t = state.subjects.get(r.about)
                if isinstance(t, Task) and t.open:
                    iid = task_to_item.get(t.id) or str(t.needs.get("item") or "")
                    if iid:
                        eval_kind = str(t.needs.get("eval_kind") or t.role)
                        out[(iid, eval_kind)] = (r, t)
            return out

        def item_prereqs_ready(iid: str, wake: WakeStep) -> bool:
            item = case.graph.items.get(iid)
            if item is None:
                return False
            if item.active_from_wake is not None and wake.index < case.wake_index(item.active_from_wake):
                return False
            use_rev = item.revised_at_wake is not None and wake.index >= case.wake_index(item.revised_at_wake)
            deps = item.revised_depends_on if use_rev and item.revised_depends_on is not None else item.depends_on
            for dep in deps:
                if dep in case.graph.items:
                    dep_item = case.graph.items[dep]
                    if dep_item.kind == "check" and item.active_from_wake is not None:
                        if dep not in completed_items:
                            return False
                    elif dep not in completed_ok_items:
                        return False
                elif dep not in answered_decisions:
                    return False
            return True

        def complete_item_run(
            at: float,
            wake_id: str,
            iid: str,
            kind: str,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
        ) -> CannedOutcome | None:
            entry = eligible_running.get((iid, kind))
            if entry is None:
                return None
            run_obj, task_obj = entry
            eligible_running.pop((iid, kind))
            outcome = case.canned_outcome(iid, kind)
            # If the canned worker opened or updated a PR, report it from the worker run before run.ended
            if pr_refs := PR_REF_RE.findall(outcome.summary):
                sha_match = HEAD_SHA_RE.search(outcome.summary)
                for pr_ref in dict.fromkeys(pr_refs):
                    pr_num = pr_ref.rsplit("#", 1)[1]
                    head_sha = sha_match.group(1) if sha_match else f"{int(pr_num):07d}"
                    append_event(
                        at - 0.05,
                        wake_id,
                        "change.reported",
                        pr_ref,
                        {"run": run_obj.id, "head": head_sha},
                        validate_tool=True,
                    )
            payload = active_adapter.inject_canned_worker(
                iid, kind, outcome, run_id=run_obj.id, task_id=task_obj.id, at=at
            )
            append_event(at, wake_id, "run.ended", run_obj.id, payload)
            completed_items.add(iid)
            completed_pairs.add((iid, kind))
            realized_order.append((wake_id, iid, kind))
            if outcome.status == "ok":
                completed_ok_items.add(iid)
            if outcome.check_passed is True:
                passed_checks.add(iid)
            return outcome

        def inject_wave(
            at: float,
            wake: WakeStep,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
        ) -> list[CannedOutcome]:
            wave = order.waves.get(wake.id, ())
            if not wave:
                return []
            eligible_snapshot = sorted({iid for iid, _ in eligible_running})
            outcomes: list[CannedOutcome] = []
            cursor = at

            if effective_wave_mode == "rank_running":
                priority_pairs = order.priority_order(case.wake_ids())
                target_count = len(wave)
                ranked_eligible = [
                    (iid, kind)
                    for iid, kind in priority_pairs
                    if (iid, kind) not in completed_pairs
                    and (iid, kind) in eligible_running
                    and item_prereqs_ready(iid, wake)
                ]
                for iid, kind in ranked_eligible[:target_count]:
                    cursor += 0.2
                    done = complete_item_run(cursor, wake.id, iid, kind, eligible_running)
                    if done is not None:
                        outcomes.append(done)
                if len(outcomes) < target_count:
                    shortfall = target_count - len(outcomes)
                    remaining = [pair for pair in priority_pairs if pair not in completed_pairs]
                    unavailable: list[tuple[str, str]] = list(remaining[:shortfall])
                    while len(unavailable) < shortfall:
                        unavailable.append((f"<shortfall-{len(unavailable) + 1}>", "<none>"))
                    for iid, kind in unavailable:
                        unmatched_wave_items.append((wake.id, iid, kind))
                    impossible_waves.append(
                        {
                            "wake_id": wake.id,
                            "mode": "rank_running",
                            "slots": dict(wake.caps),
                            "requested_count": target_count,
                            "requested": [[iid, kind] for iid, kind in wave],
                            "eligible_running": eligible_snapshot,
                            "eligible_ranked": [[iid, kind] for iid, kind in ranked_eligible],
                            "completed": [[o.item_id, o.kind] for o in outcomes],
                            "shortfall": shortfall,
                            "unavailable": [[iid, kind] for iid, kind in unavailable],
                            "reason": (
                                f"wake {wake.id}: rank_running requested {target_count} completions but only "
                                f"{len(outcomes)} eligible already-running items matched B priorities from "
                                f"frozen running set {eligible_snapshot} "
                                f"(slots={dict(wake.caps)}; shortfall={shortfall})"
                            ),
                        }
                    )
                return outcomes

            missed: list[tuple[str, str]] = []
            for iid, kind in wave:
                cursor += 0.2
                done = complete_item_run(cursor, wake.id, iid, kind, eligible_running)
                if done is not None:
                    outcomes.append(done)
                else:
                    missed.append((iid, kind))
            if missed:
                impossible_waves.append(
                    {
                        "wake_id": wake.id,
                        "mode": effective_wave_mode,
                        "slots": dict(wake.caps),
                        "requested": [[iid, kind] for iid, kind in wave],
                        "eligible_running": eligible_snapshot,
                        "unavailable": [[iid, kind] for iid, kind in missed],
                        "reason": (
                            f"wake {wake.id}: requested {[iid for iid, _ in wave]} cannot execute against "
                            f"frozen running set {eligible_snapshot} "
                            f"(slots={dict(wake.caps)}); unavailable={[iid for iid, _ in missed]}"
                        ),
                    }
                )
                if effective_wave_mode == "fixed_waves":
                    for iid, kind in missed:
                        unmatched_wave_items.append((wake.id, iid, kind))
                else:
                    # running_first: rank ONLY already-running items from the frozen start-of-wake set
                    pref_pairs = [pair for pair in order.priority_order(case.wake_ids()) if pair not in completed_pairs]
                    slots_needed = len(missed)
                    for pref_iid, pref_kind in pref_pairs:
                        if slots_needed <= 0:
                            break
                        if (pref_iid, pref_kind) in eligible_running:
                            cursor += 0.2
                            done = complete_item_run(cursor, wake.id, pref_iid, pref_kind, eligible_running)
                            if done is not None:
                                outcomes.append(done)
                                slots_needed -= 1
                                wave_reassignments.append(
                                    {
                                        "wake_id": wake.id,
                                        "completed": [pref_iid, pref_kind],
                                        "deferred": [list(m) for m in missed],
                                    }
                                )
                    if slots_needed > 0:
                        for iid, kind in missed[len(missed) - slots_needed :]:
                            unmatched_wave_items.append((wake.id, iid, kind))
            return outcomes

        elapsed_wall = 0.0
        missing_wall = False
        wakes_executed = 0
        last_stop = check_run_stop(case, wake_count=0, wall_seconds=0.0)
        carry_seq_for_next_wake: int | None = None
        planned_trace_id = f"offline-{case.id}-{order.id}-{config.name}-rep{repeat}"
        coord_id = coordinator_identity(coord_fn, coordinator_id=coordinator_id)
        active_rev = runtime_rev if runtime_rev is not None else runtime_revision()
        actual_system_prompt = (
            system_prompt
            if system_prompt is not None
            else resolve_actual_system_prompt(config, role=case.role, project_context=case.project_context)
        )
        cfg_key = (
            config_isolation_key(
                config,
                system_prompt=actual_system_prompt,
                role=case.role,
                project_context=case.project_context,
                coordinator_id=coord_id,
                runtime_rev=active_rev,
            )
            if coord_id is not None
            else ""
        )
        reuse_allowed = deduplicator is not None and coord_id is not None
        if deduplicator is not None and coord_id is None:
            notes.append("reuse declined: coordinator lacks explicit scoped coordinator_id")
        history: list[HistoryStep] = []
        wake_provenances: list[WakeProvenance] = []

        def _measured_wake_usage(wid: str) -> WakeUsage:
            raw_wall = (
                wake_wall_seconds[wid]
                if wake_wall_seconds is not None and wid in wake_wall_seconds
                else default_wake_wall_seconds
            )
            wall_val = float(raw_wall) if raw_wall is not None else None
            stream = wake_streams.get(wid) if wake_streams is not None else None
            if stream is None:
                return WakeUsage(wall_seconds=wall_val)
            return WakeUsage(
                wall_seconds=wall_val,
                input_tokens=stream.input_tokens,
                cached_input_tokens=stream.cached_input_tokens,
                cache_write_tokens=stream.cache_write_tokens,
                output_tokens=stream.output_tokens,
                first_call_input_tokens=stream.first_call_input_tokens,
                dollars=stream.dollars,
            )

        for wake in case.wakes:
            last_stop = check_run_stop(
                case,
                wake_count=wakes_executed,
                wall_seconds=None if missing_wall else elapsed_wall,
                known_wall_seconds=elapsed_wall if missing_wall else None,
            )
            if last_stop.should_stop:
                break

            wakes_executed += 1
            t = wake.at
            seq_before_wake = carry_seq_for_next_wake if carry_seq_for_next_wake is not None else state.seq
            carry_seq_for_next_wake = None
            # Freeze the eligible running set at the start of the wake: no same-wake dispatch/completion
            eligible_running = active_worker_runs()
            record_marker(t, "eval.wake.started", wake.id, {"wake_id": wake.id, "caps": dict(wake.caps)})

            for hid in wake.holds_applied:
                active_holds.add(hid)
                hold = case.graph.holds.get(hid)
                record_marker(
                    t + 0.05,
                    "eval.hold.applied",
                    hid,
                    {"wake_id": wake.id, "scope": hold.scope if hold else hid},
                )
            for hid in wake.holds_released:
                active_holds.discard(hid)
                hold = case.graph.holds.get(hid)
                record_marker(
                    t + 0.05,
                    "eval.hold.released",
                    hid,
                    {"wake_id": wake.id, "scope": hold.scope if hold else hid},
                )

            # Deliver all owner_messages via real owner.said events (incl. mid-drive corrections and scoped holds)
            ev_t = t + 0.06
            for idx_m, msg in enumerate(wake.owner_messages, start=1):
                if getattr(state.subjects.get(case.lane), "run", None) is not None:
                    close_owner_run(ev_t, wake.id)
                    ev_t += 0.05
                msg_id = str(msg.get("id") or f"{case.ask_id}-{wake.id}-msg-{idx_m}")
                msg_text = str(msg.get("text") or "")
                append_event(
                    ev_t,
                    wake.id,
                    "owner.said",
                    msg_id,
                    {"text": msg_text, "about": ask_id, "channel": f"web/{case.lane}"},
                )
                ev_t += 0.06

            # Deliver owner answers with actual verbatim ruling words
            for ans in wake.owner_answers:
                case_did = str(ans.get("decision_id") or "")
                rdid = decision_runtime_ids.get(case_did)
                if rdid and isinstance(state.subjects.get(rdid), Decision) and state[rdid].open:
                    raw_words = ans.get("words")
                    if not (isinstance(raw_words, str) and raw_words.strip()):
                        rid = ans.get("ruling_id")
                        raw_words = case.graph.rulings.get(rid, "") if isinstance(rid, str) else ""
                    ruling_words = str(raw_words or "").strip()
                    choice = str(ans.get("choice") or "")
                    ans_payload: dict[str, Any] = {"answer": choice or ruling_words}
                    if ruling_words:
                        ans_payload["words"] = ruling_words
                    append_event(
                        ev_t,
                        wake.id,
                        "decision.answered",
                        rdid,
                        ans_payload,
                    )
                    answered_decisions.add(case_did)
                    ev_t += 0.1

            completed_this_wake: list[CannedOutcome] = []
            if wake.index >= 2:
                completed_this_wake.extend(inject_wave(max(t + 1.0, ev_t + 0.2), wake, eligible_running))

            wake_log_events = [
                ev
                for ev in log.events(after=seq_before_wake)
                if not (ev.subject in owner_run_ids and ev.kind in ("run.started", "run.ended", "inbox.read"))
            ]
            wake_input = (
                active_adapter.translate_wake_input(
                    case,
                    order,
                    wake,
                    completed_this_wake,
                    state=state,
                    lane_id=case.lane,
                    wake_events=wake_log_events,
                    completed_items=completed_items,
                )
                if isinstance(active_adapter, StructuredDriveAdapter)
                else active_adapter.translate_wake_input(
                    case,
                    order,
                    wake,
                    completed_this_wake,
                    state=state,
                    lane_id=case.lane,
                    wake_events=wake_log_events,
                )
            )
            wake_inputs.append(wake_input)

            view = OfflineSessionView(
                case=case,
                order_id=order_id,
                lane_id=case.lane,
                ask_id=ask_id,
                state=state,
                item_task_ids=item_task_ids,
                decision_runtime_ids=decision_runtime_ids,
                completed_items=completed_items,
                completed_ok_items=completed_ok_items,
                passed_checks=passed_checks,
                presented_decisions=presented_decisions,
                answered_decisions=answered_decisions,
                recorded_rulings=recorded_rulings,
                active_holds=active_holds,
                default_repo=active_adapter.default_repo,
            )
            in_dig = wake_input_digest(wake_input)
            hist_dig = history_digest(history)
            dkey = (
                wake_dedup_key(
                    case_id=case.id,
                    config=config,
                    wake_input=wake_input,
                    history=history,
                    repeat=repeat,
                    order_id=order_id,
                    config_key=cfg_key,
                )
                if coord_id is not None
                else ""
            )

            def _dispatch_wake(
                _wake: WakeStep = wake,
                _wi: dict[str, Any] = wake_input,
                _view: OfflineSessionView = view,
            ) -> tuple[list[RuntimeAction], WakeUsage]:
                return list(coord_fn(_wake, _wi, _view)), _measured_wake_usage(_wake.id)

            if reuse_allowed:
                assert deduplicator is not None and coord_id is not None
                actions, measured_usage, hit = deduplicator.dispatch_or_reuse(
                    case_id=case.id,
                    config=config,
                    wake_input=wake_input,
                    history=history,
                    repeat=repeat,
                    order_id=order_id,
                    trace_id=planned_trace_id,
                    wake_id=wake.id,
                    dispatch=_dispatch_wake,
                    system_prompt=actual_system_prompt,
                    role=case.role,
                    project_context=case.project_context,
                    coordinator_id=coord_id,
                    runtime_rev=active_rev,
                )
            else:
                actions, measured_usage = _dispatch_wake()
                hit = None

            act_dig = actions_digest(actions)
            wake_reused = hit is not None
            if wake_reused:
                assert hit is not None
                wake_provenances.append(
                    WakeProvenance(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        dedup_key=dkey,
                        wake_input_digest=in_dig,
                        history_digest=hist_dig,
                        reused=True,
                        source_order_id=hit.source_order_id,
                        source_repeat=hit.source_repeat,
                        source_trace_id=hit.source_trace_id,
                        source_wake_id=hit.source_wake_id,
                        reason=(
                            f"reused exact model-visible input and ordered history from "
                            f"{hit.source_order_id} ({hit.source_wake_id})"
                        ),
                        actions_digest=act_dig,
                    )
                )
            else:
                indep_reason = (
                    "dispatched independently (reuse declined: no explicit coordinator_id)"
                    if deduplicator is not None and coord_id is None
                    else "dispatched independently"
                )
                wake_provenances.append(
                    WakeProvenance(
                        wake_id=wake.id,
                        wake_index=wake.index,
                        dedup_key=dkey,
                        wake_input_digest=in_dig,
                        history_digest=hist_dig,
                        reused=False,
                        reason=indep_reason,
                        actions_digest=act_dig,
                    )
                )
            history.append(
                HistoryStep(
                    wake_id=wake.id,
                    wake_input_digest=in_dig,
                    actions_digest=act_dig,
                )
            )
            act_t = t + 5.0
            for act_kind, act_subj, act_data in actions:
                act_t += 0.2
                append_event(act_t, wake.id, act_kind, act_subj, act_data, validate_tool=True)
                view.state = state

            # Special mid-drive rebinding: after revised item-index-migration task is created, rebind item-query-bench
            if case.id == "mid-drive-correction" and wake.index == 2:
                bench_tid = item_task_ids.get("item-query-bench")
                new_mig_tid = item_task_ids.get("item-index-migration")
                if bench_tid and new_mig_tid and isinstance(bt := state.subjects.get(bench_tid), Task) and bt.open:
                    if bt.after != (new_mig_tid,):
                        act_t += 0.2
                        append_event(
                            act_t, wake.id, "task.updated", bench_tid, {"after": [new_mig_tid]}, validate_tool=True
                        )

            close_owner_run(act_t + 0.3, wake.id)

            if measured_usage.wall_seconds is not None:
                elapsed_wall += measured_usage.wall_seconds
            else:
                missing_wall = True

            if wake_reused:
                assert hit is not None
                record_marker(
                    act_t + 2.0,
                    "eval.wake.ended",
                    wake.id,
                    {
                        "wake_id": wake.id,
                        "dedup_reused": True,
                        "dedup_key": dkey,
                        "source_order_id": hit.source_order_id,
                        "source_repeat": hit.source_repeat,
                        "source_trace_id": hit.source_trace_id,
                        "source_wake_id": hit.source_wake_id,
                        "source_usage": measured_usage.to_dict(),
                    },
                )
            else:
                ended_payload: dict[str, Any] = {"wake_id": wake.id, "dedup_key": dkey}
                if measured_usage.wall_seconds is not None:
                    ended_payload["wall_seconds"] = measured_usage.wall_seconds
                if measured_usage.input_tokens is not None:
                    ended_payload["input_tokens"] = measured_usage.input_tokens
                    ended_payload["cached_input_tokens"] = measured_usage.cached_input_tokens or 0
                    ended_payload["cache_write_tokens"] = measured_usage.cache_write_tokens or 0
                    ended_payload["output_tokens"] = measured_usage.output_tokens or 0
                if measured_usage.first_call_input_tokens is not None:
                    ended_payload["first_call_input_tokens"] = measured_usage.first_call_input_tokens
                if measured_usage.dollars is not None:
                    ended_payload["dollars"] = measured_usage.dollars
                record_marker(act_t + 2.0, "eval.wake.ended", wake.id, ended_payload)

            # If the case explicitly declares a wake-1 wave (e.g. failed-check-scoped-hold), run it
            # AFTER wake 1 ends as a frozen inter-wake transition before wake 2 starts (no same-wake
            # completion inside wake 1, and carry its events into wake 2's wake_input).
            if wake.index == 1 and order.waves.get(wake.id):
                carry_seq_for_next_wake = state.seq
                post_w1_eligible = active_worker_runs()
                inject_wave(act_t + 5.0, wake, post_w1_eligible)
                close_owner_run(act_t + 6.0, wake.id)
                notes.append(
                    f"{wake.id}: executed case-declared wake-1 wave in frozen post-wake-1 transition before wake 2"
                )

        # Verify pure SQLite replay from seq 0 matches live folded state
        replayed = log.replay(rebuild=True)
        replay_ok = replayed.seq == state.seq and set(replayed.subjects) == set(state.subjects)
        log_count = len(log.events())

        # Sort combined events deterministically by (at, seq) before translating to canonical DriveTrace
        combined_events.sort(key=lambda e: (e["at"], e["seq"]))
        provenance = build_trace_provenance(
            config_key=cfg_key,
            wakes=wake_provenances,
            runtime_revision=active_rev,
            coordinator_id=coord_id or "",
        )
        trace = replace(
            active_adapter.translate_runtime_events(
                case,
                order,
                config,
                repeat,
                combined_events,
                (),
                wake_streams or {},
            ),
            provenance=provenance.to_dict(),
        )
        metrics = score_trace(case, trace)
        final_stop = check_run_stop(
            case,
            wake_count=wakes_executed,
            wall_seconds=None if (wakes_executed == 0 or missing_wall) else elapsed_wall,
            known_wall_seconds=elapsed_wall if (wakes_executed > 0 and missing_wall) else None,
        )
        realized_tuple = tuple(realized_order)
        if effective_wave_mode == "rank_running":
            prio_idx = {pair: idx for idx, pair in enumerate(order.priority_order(case.wake_ids()))}
            per_wake_ok = True
            for w in case.wakes:
                w_realized = [(iid, kind) for wid, iid, kind in realized_tuple if wid == w.id]
                if len(w_realized) != len(order.waves.get(w.id, ())):
                    per_wake_ok = False
                    break
                idxs = [prio_idx.get(pair, -1) for pair in w_realized]
                if any(i < 0 for i in idxs) or idxs != sorted(idxs):
                    per_wake_ok = False
                    break
            order_matched = (
                per_wake_ok
                and len(realized_tuple) == len(requested_order)
                and not unmatched_wave_items
                and not wave_reassignments
                and not impossible_waves
            )
        else:
            order_matched = (
                realized_tuple == requested_order
                and not unmatched_wave_items
                and not wave_reassignments
                and not impossible_waves
            )

        return OfflineRunResult(
            trace=trace,
            metrics=metrics,
            wake_inputs=tuple(wake_inputs),
            store_path=db_path,
            log_event_count=log_count,
            replay_state_matches=replay_ok,
            requested_order=requested_order,
            realized_order=realized_tuple,
            order_matched=order_matched,
            unmatched_wave_items=tuple(unmatched_wave_items),
            wave_reassignments=tuple(wave_reassignments),
            impossible_waves=tuple(impossible_waves),
            stop_check=final_stop,
            live_execution_authorized=False,
            notes=tuple(notes),
            digest_version=INPUT_DIGEST_VERSION,
            input_digest=trace.input_digest,
            wave_mode=wave_mode,
            order_selection_mode=order.selection_mode,
            provenance=provenance,
        )
    finally:
        stack.close()
