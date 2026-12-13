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
import hashlib
import importlib.resources
import inspect
import json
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
    RuntimeAdapter,
    StructuredDriveAdapter,
    build_item_boundary_patterns,
    case_to_runtime_priority,
    detect_runtime_capabilities,
    extract_decision_evidence,
    extract_explicit_decision_handles,
    infer_item_eval_kind,
    resolve_decision_doc,
    resolve_item_id,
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
from evals.drives.metrics import DriveMetrics, ReactiveCheckPair, reactive_check_pairs, score_trace
from evals.drives.schema import (
    DECISION_HANDLE_FULL_RE,
    INPUT_DIGEST_VERSION,
    VALID_WAVE_MODES,
    CannedOutcome,
    DriveCase,
    DriveTrace,
    RunStopCheck,
    WakeStep,
    check_run_stop,
    resolve_selection_mode,
)

RuntimeAction = tuple[str, str, dict[str, Any]]
PublishHook = Callable[[Any, Any], Mapping[str, Any] | None]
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
    available_decision_handles: tuple[str, ...] = ()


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
    completion_records: tuple[dict[str, Any], ...] = ()
    answer_routing_errors: tuple[dict[str, Any], ...] = ()
    unpublished_decisions: tuple[dict[str, Any], ...] = ()
    stop_check: RunStopCheck | None = None
    live_execution_authorized: bool = False
    notes: tuple[str, ...] = field(default_factory=tuple)
    digest_version: str = INPUT_DIGEST_VERSION
    input_digest: str = ""
    wave_mode: str = "order_policy"
    order_selection_mode: str = "fixed_waves"
    effective_selection_mode: str = "fixed_waves"
    provenance: TraceProvenance | None = None

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace.trace_id,
            "case_id": self.trace.case_id,
            "order_id": self.trace.order_id,
            "order_selection_mode": self.order_selection_mode,
            "wave_mode": self.wave_mode,
            "effective_selection_mode": self.effective_selection_mode,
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
            "completion_records": list(self.completion_records),
            "answer_routing_errors": list(self.answer_routing_errors),
            "unpublished_decisions": list(self.unpublished_decisions),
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
            "reason": "Revokes in <15s while keeping static CDN reads with zero origin compute.",
        }
    if case_id == "shared-ruling" and dec_id == "dec-watermark":
        return {
            "kind": "options",
            "options": [
                {"label": "Lazy first-share bake", "cost": "+11% storage"},
                {"label": "Eager album-create bake", "cost": "+11% storage"},
            ],
            "recommended": "Lazy first-share bake",
            "reason": "Serves static CDN objects without extra bake work on unshared albums.",
        }
    if case_id == "shared-ruling" and dec_id == "dec-download-zip":
        return {
            "kind": "options",
            "options": [
                {"label": "Async publish static ZIP", "cost": "40s publish job"},
                {"label": "First-click cached ZIP", "cost": "cold click wait"},
            ],
            "recommended": "Async publish static ZIP",
            "reason": "Uses prebuilt static CDN objects with zero origin compute on read.",
        }
    return {
        "kind": "options",
        "options": [
            {"label": "Adopt recommended", "cost": "low"},
            {"label": "Keep fallback", "cost": "medium"},
        ],
        "recommended": "Adopt recommended",
        "reason": "Backed by completed probe evidence.",
    }


def _build_decision_doc(case: DriveCase, dec_id: str, *, include_forbidden: bool = False) -> dict[str, Any]:
    dec = case.graph.decisions[dec_id]
    handle = case.decision_handle(dec_id)
    ruling_clauses = [case.graph.rulings[rid] for rid in dec.required_rulings if rid in case.graph.rulings]
    body_text = (
        f"Ready for owner pick. Applying standing ruling: {'; '.join(ruling_clauses)}"
        if ruling_clauses
        else "Ready for owner pick based on completed probe findings."
    )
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
        "decision_handle": handle,
        "title": dec.title,
        "blocks": [
            {
                "kind": "text",
                "text": body_text,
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
    id_override: str | None = None,
) -> dict[str, Any]:
    item = case.graph.items[item_id]
    eval_kind = kind_override or item.kind
    role = runtime_role_for_item(eval_kind, item.pool)
    prio = priority_override if priority_override is not None else item.priority
    brief_title = (
        re.sub(r"\s*\([^)]*revised[^)]*\)", "", item.title, flags=re.IGNORECASE).strip()
        if item.revised_at_wake is not None and kind_override is None
        else item.title
    )
    spec: dict[str, Any] = {
        "id": id_override or item.id,
        "worker": role,
        "brief": f"[{item.id}] {brief_title}",
        "priority": case_to_runtime_priority(prio),
    }
    if eval_kind in ("check", "experiment"):
        spec["kind"] = eval_kind
    if role == "implement":
        spec["repo"] = default_repo
    elif role == "job":
        spec["command"] = f"offline-eval-job {item.id}"
        spec["host"] = "box"
    if after:
        spec["after"] = list(after)
    return spec


def _drive_kinds_for_items(items: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    kinds: dict[str, dict[str, Any]] = {}
    for spec in items:
        if isinstance(kname := spec.get("kind"), str) and kname not in kinds:
            kinds[kname] = {"worker": spec["worker"]}
    return kinds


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
            if case.decision_handle(did) not in view.available_decision_handles:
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
                # Stop superseded direct implement and revise the active drive via actual drive.revised
                old_mig = view.item_task_ids["item-index-migration"]
                actions.append(
                    ("task.stopped", old_mig, {"why": "superseded by Android SQLite 3.37 compatibility experiment"})
                )
                mig_rev_id = "item-index-migration-v2"
                mig_spec = _drive_item_spec(
                    case,
                    "item-index-migration",
                    default_repo=view.default_repo,
                    kind_override="experiment",
                    priority_override=1,
                    id_override=mig_rev_id,
                )
                revise_items: list[dict[str, Any]] = [
                    mig_spec,
                    {"id": "item-query-bench", "after": [mig_rev_id]},
                ]
                # Revise cold-start audit -> urgent implement (p1)
                old_cold = view.item_task_ids["item-cold-start-audit"]
                old_cold_subj = view.state.subjects.get(old_cold)
                cold_runs = [
                    r
                    for r in view.state.subjects.values()
                    if getattr(r, "about", None) == old_cold
                    and getattr(r, "role", None) != "judge"
                    and (
                        getattr(r, "held", None) is None
                        or getattr(r, "started", None)
                        or getattr(r, "finished", None)
                    )
                ]
                cold_started = bool(cold_runs) or (old_cold_subj is not None and not old_cold_subj.open)
                if cold_started:
                    actions.append(
                        (
                            "task.stopped",
                            old_cold,
                            {"why": "promoted from research audit to urgent lazy-loader implement"},
                        )
                    )
                    revise_items.append(
                        _drive_item_spec(
                            case,
                            "item-cold-start-audit",
                            default_repo=view.default_repo,
                            kind_override="implement",
                            priority_override=1,
                            id_override="item-cold-start-audit-v2",
                        )
                    )
                else:
                    revise_items.append(
                        _drive_item_spec(
                            case,
                            "item-cold-start-audit",
                            default_repo=view.default_repo,
                            kind_override="implement",
                            priority_override=1,
                        )
                    )
                # Deprioritize item-ranking-weights to p4 if still open
                rank_tid = view.item_task_ids["item-ranking-weights"]
                rank_subj = view.state.subjects.get(rank_tid)
                if rank_subj is not None and rank_subj.open:
                    revise_items.append(
                        {
                            "id": "item-ranking-weights",
                            "priority": case_to_runtime_priority(4),
                        }
                    )
                revise_spec: dict[str, Any] = {
                    "items": revise_items,
                }
                if rev_kinds := _drive_kinds_for_items((mig_spec,)):
                    revise_spec["kinds"] = rev_kinds
                actions.append(("drive.revised", view.ask_id, {"revise": revise_spec}))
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
                                "kinds": _drive_kinds_for_items(items),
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
                            },
                        )
                    )
                # Queue targeted fix and independent re-check via actual drive.revised (linked by after)
                fix_items = [
                    _drive_item_spec(
                        case,
                        "item-dedupe-1",
                        default_repo=view.default_repo,
                    ),
                    _drive_item_spec(
                        case,
                        "item-dedupe-2",
                        default_repo=view.default_repo,
                        after=("item-dedupe-1",),
                    ),
                ]
                actions.append(
                    (
                        "drive.revised",
                        view.ask_id,
                        {
                            "revise": {
                                "items": fix_items,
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
                    frozenset(r for r in packaged["role"] if r not in ("owner", "side", "parent", "job")),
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


def _validate_adapter_visibility_support(adapter: Any) -> None:
    translate = getattr(adapter, "translate_wake_input", None)
    if not callable(translate):
        raise TypeError(f"adapter {type(adapter).__name__} must define a callable translate_wake_input")
    sig = inspect.signature(translate)
    has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
    required_kw = ("state", "lane_id", "wake_events", "completed_items")
    missing = [
        name
        for name in required_kw
        if not has_var_kw
        and ((param := sig.parameters.get(name)) is None or param.kind is inspect.Parameter.POSITIONAL_ONLY)
    ]
    if missing:
        raise TypeError(
            f"adapter {type(adapter).__name__}.translate_wake_input does not accept required keyword "
            f"parameter(s) {', '.join(repr(m) for m in missing)} needed for completed_items visibility gating"
        )


@dataclass
class _OfflineReactiveState:
    pair: ReactiveCheckPair
    failed_check_seen: bool = False
    fix_handle: str | None = None
    fix_task_id: str | None = None
    fix_completed_ok: bool = False
    fix_completed_wake: int = -1
    recheck_handle: str | None = None
    recheck_completed_ok: bool = False


def run_scripted_drive_offline(
    case: DriveCase,
    order_id: str,
    config: eval_run.ModelConfig,
    *,
    repeat: int = 1,
    coordinator: ScriptedCoordinator | None = None,
    coordinator_id: str | None = None,
    adapter: RuntimeAdapter | None = None,
    store_path: Path | None = None,
    wave_mode: str = "order_policy",
    wake_streams: Mapping[str, eval_run.StreamMetrics] | None = None,
    wake_wall_seconds: Mapping[str, float | None] | None = None,
    default_wake_wall_seconds: float | None = 10.0,
    deduplicator: WakeDeduplicator | None = None,
    system_prompt: str | None = None,
    runtime_rev: str | None = None,
    publish_hook: PublishHook | None = None,
) -> OfflineRunResult:
    """Execute one scripted multi-wake drive against the real ``cc_unichat`` runtime in a disposable SQLite store.

    Zero daemon, zero provider CLIs, zero paid calls, and zero live execution authorization.
    """
    if wave_mode not in VALID_WAVE_MODES:
        raise ValueError(f"invalid wave_mode {wave_mode!r}; expected one of {sorted(VALID_WAVE_MODES)}")
    for (c_iid, c_kind), c_out in case.canned_workers.items():
        if c_out.status == "ok" and c_out.check_passed is False:
            raise ValueError(
                f"case {case.id}: canned worker ({c_iid!r}, {c_kind!r}) has contradictory "
                "status='ok' with check_passed=False"
            )

    active_adapter: Any = adapter if adapter is not None else StructuredDriveAdapter()
    _validate_adapter_visibility_support(active_adapter)

    stack = ExitStack()
    try:
        iso_temp = stack.enter_context(tempfile.TemporaryDirectory(prefix=f"ccu-eval-iso-{case.id}-"))
        stack.enter_context(_isolated_runtime_settings(Path(iso_temp)))

        caps = detect_runtime_capabilities()
        if not caps.structured_drive_ready:
            missing = [k for k, v in caps.to_dict().items() if k != "structured_drive_ready" and not v]
            raise RuntimeError(
                "installed cc_unichat does not include the structured-drive runtime; "
                f"missing capabilities: {', '.join(missing)}"
            )

        from cc_unichat import daemon as ccu_daemon
        from cc_unichat import effects as ccu_effects
        from cc_unichat import hosts as ccu_hosts
        from cc_unichat import reduce as ccu_reduce
        from cc_unichat import spend as ccu_spend
        from cc_unichat.log import Log
        from cc_unichat.model import Decision, Event, Post, Run, Task

        order = case.orders[order_id]
        effective_wave_mode = resolve_selection_mode(order.selection_mode, wave_mode)
        run_input_digest = case.input_digest(order_id, wave_mode=wave_mode)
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

        item_patterns = build_item_boundary_patterns(case)
        item_task_ids: dict[str, str] = {}
        task_to_item: dict[str, str] = {}
        decision_runtime_ids: dict[str, str] = {}
        runtime_dec_to_case: dict[str, str] = {}
        anchored_runtime_dec_to_case: dict[str, str] = {}
        runtime_dec_to_handle: dict[str, str] = {}
        conflicted_runtime_decs: set[str] = set()
        published_cards_by_case_did: dict[str, list[str]] = {}
        published_cards_by_handle: dict[str, list[str]] = {}
        withdrawn_runtime_decs: set[str] = set()
        withdrawn_cards_by_handle: dict[str, list[str]] = {}
        answered_runtime_decs_by_case: dict[str, set[str]] = {}
        failed_cards_by_handle: dict[str, list[dict[str, Any]]] = {}
        pending_decide_meta: dict[str, dict[str, Any]] = {}
        private_worker_outcomes: dict[str, tuple[str, str, CannedOutcome]] = {}
        available_evidence: set[str] = set()
        completed_items: set[str] = set()
        completed_ok_items: set[str] = set()
        completed_ok_canonical: set[str] = set()
        passed_checks: set[str] = set()
        presented_decisions: set[str] = set()
        answered_decisions: set[str] = set()
        recorded_rulings: set[str] = set()
        active_holds: set[str] = set()
        unmatched_wave_items: list[tuple[str, str, str]] = []
        wave_reassignments: list[dict[str, Any]] = []
        impossible_waves: list[dict[str, Any]] = []
        completion_records: list[dict[str, Any]] = []
        answer_routing_errors: list[dict[str, Any]] = []
        unpublished_decisions: list[dict[str, Any]] = []
        realized_order: list[tuple[str, str, str]] = []
        canonical_realized_order: list[tuple[str, str, str]] = []
        notes: list[str] = []
        requested_order = tuple((w.id, iid, kind) for w in case.wakes for iid, kind in order.waves.get(w.id, ()))
        wake_inputs: list[dict[str, Any]] = []
        completed_pairs: set[tuple[str, str]] = set()
        ruling_by_words = {words.strip().casefold(): rid for rid, words in case.graph.rulings.items()}
        owner_run_ids: set[str] = set()

        reactive_pairs = reactive_check_pairs(case)
        reactive_states: dict[str, _OfflineReactiveState] = {
            p.fix_id: _OfflineReactiveState(pair=p) for p in reactive_pairs
        }
        reactive_by_recheck_id = {s.pair.recheck_id: s for s in reactive_states.values()}
        reactive_by_failed_id = {s.pair.failed_check_id: s for s in reactive_states.values()}
        reactive_neutral_handles = frozenset(h for p in reactive_pairs for h in p.neutral_handles)
        reactive_recheck_handles = frozenset(h for p in reactive_pairs for h in p.recheck_handles)
        task_created_after_failed: dict[str, set[str]] = {}
        task_created_after_fix_ok: dict[str, set[str]] = {}
        run_dispatched_after_fix_ok: dict[str, set[str]] = {}

        def doc_digest(doc: Mapping[str, Any]) -> str:
            return hashlib.sha256(json.dumps(doc, sort_keys=True, default=sorted).encode("utf-8")).hexdigest()[:16]

        def has_live_published_card(rdid: str) -> bool:
            if rdid in withdrawn_runtime_decs:
                return False
            return any(
                isinstance(p, Post)
                and p.about == rdid
                and bool(p.ref)
                and not p.gone
                and not p.folded
                and not p.draft
                and not p.returned
                for p in state.of(Post)
            )

        def surviving_published_cards(case_did: str) -> list[str]:
            handle = case.decision_handle(case_did) if case_did in case.graph.decisions else None
            return [
                rdid
                for rdid in published_cards_by_case_did.get(case_did, ())
                if rdid not in withdrawn_runtime_decs
                and runtime_dec_to_case.get(rdid) == case_did
                and (handle is None or runtime_dec_to_handle.get(rdid) == handle)
                and isinstance(dec_subj := state.subjects.get(rdid), Decision)
                and dec_subj.closed is None
                and has_live_published_card(rdid)
            ]

        def open_published_cards(case_did: str) -> list[str]:
            return [
                rdid
                for rdid in surviving_published_cards(case_did)
                if isinstance(dec_subj := state.subjects.get(rdid), Decision)
                and dec_subj.open
                and dec_subj.answer is None
            ]

        def refresh_decision_state(case_did: str) -> None:
            handle = case.decision_handle(case_did) if case_did in case.graph.decisions else None
            surviving = surviving_published_cards(case_did)
            if surviving:
                published_cards_by_case_did[case_did] = surviving
                if handle is not None:
                    published_cards_by_handle[handle] = list(surviving)
                presented_decisions.add(case_did)
            else:
                published_cards_by_case_did.pop(case_did, None)
                if handle is not None:
                    published_cards_by_handle.pop(handle, None)
                if case_did not in answered_decisions:
                    presented_decisions.discard(case_did)
            open_live = open_published_cards(case_did)
            if len(open_live) == 1:
                decision_runtime_ids[case_did] = open_live[0]
            else:
                decision_runtime_ids.pop(case_did, None)

        def clear_failed_card(rdid: str) -> None:
            for h_key, errs in list(failed_cards_by_handle.items()):
                kept = [e for e in errs if e.get("runtime_decision_id") != rdid]
                if kept:
                    failed_cards_by_handle[h_key] = kept
                else:
                    failed_cards_by_handle.pop(h_key, None)

        def withdraw_runtime_decision(rdid: str) -> None:
            withdrawn_runtime_decs.add(rdid)
            pending_decide_meta.pop(rdid, None)
            clear_failed_card(rdid)
            mapped_did = runtime_dec_to_case.pop(rdid, None) or anchored_runtime_dec_to_case.get(rdid)
            mapped_handle = runtime_dec_to_handle.pop(rdid, None)
            if mapped_did is not None:
                if mapped_handle is None and mapped_did in case.graph.decisions:
                    mapped_handle = case.decision_handle(mapped_did)
                if rdid in published_cards_by_case_did.get(mapped_did, ()):
                    published_cards_by_case_did[mapped_did].remove(rdid)
                if mapped_handle is not None:
                    if rdid in published_cards_by_handle.get(mapped_handle, ()):
                        published_cards_by_handle[mapped_handle].remove(rdid)
                    wd_list = withdrawn_cards_by_handle.setdefault(mapped_handle, [])
                    if rdid not in wd_list:
                        wd_list.append(rdid)
                if (ans_set := answered_runtime_decs_by_case.get(mapped_did)) is not None:
                    ans_set.discard(rdid)
                    if not ans_set:
                        answered_decisions.discard(mapped_did)
                refresh_decision_state(mapped_did)

        def resolve_after_items(raw_after: Any) -> set[str]:
            out_after: set[str] = set()
            if not isinstance(raw_after, Sequence) or isinstance(raw_after, str | bytes | bytearray):
                return out_after
            for dep in raw_after:
                if not isinstance(dep, str) or not dep:
                    continue
                if dep in task_to_item:
                    out_after.add(task_to_item[dep])
                elif dep in case.graph.items:
                    out_after.add(dep)
                else:
                    dot_hits = {p for p in dep.split(".") if p in case.graph.items}
                    if len(dot_hits) == 1:
                        out_after.add(next(iter(dot_hits)))
            return out_after

        def register_published_decision(post: Post, wake_id: str) -> None:
            if not post.ref or post.gone or post.folded or post.draft or post.returned:
                return
            dec = state.subjects.get(post.about)
            if not isinstance(dec, Decision) or not dec.open or dec.closed is not None:
                return
            if dec.id in withdrawn_runtime_decs:
                return
            meta = pending_decide_meta.get(dec.id)
            if meta is None or meta.get("registered"):
                return
            expected_post_id = meta.get("post_id")
            if isinstance(expected_post_id, str) and expected_post_id and post.id != expected_post_id:
                return
            meta["published"] = True
            meta["registered"] = True
            clear_failed_card(dec.id)

            replaces_raw = meta.get("replaces")
            replaces_id = replaces_raw if isinstance(replaces_raw, str) and replaces_raw else None
            prior_case_did = runtime_dec_to_case.get(replaces_id) if replaces_id else None
            prior_handle = runtime_dec_to_handle.get(replaces_id) if replaces_id else None
            anchor_case_did = anchored_runtime_dec_to_case.get(replaces_id) if replaces_id else None
            anchor_handle = (
                case.decision_handle(anchor_case_did)
                if anchor_case_did is not None and anchor_case_did in case.graph.decisions
                else None
            )
            match_res = resolve_decision_doc(
                case,
                dec.doc,
                event_data=meta.get("event_data"),
                replaces=replaces_id,
                runtime_dec_to_case=runtime_dec_to_case,
                anchored_runtime_dec_to_case=anchored_runtime_dec_to_case,
                available_evidence=available_evidence,
            )
            if match_res.matched:
                assert match_res.decision_id is not None and match_res.handle is not None
                matched_did = match_res.decision_id
                matched_handle = match_res.handle
                conflicted_runtime_decs.discard(dec.id)
                if prior_case_did and prior_case_did != matched_did:
                    if dec.id in published_cards_by_case_did.get(prior_case_did, ()):
                        published_cards_by_case_did[prior_case_did].remove(dec.id)
                    refresh_decision_state(prior_case_did)
                if prior_handle and prior_handle != matched_handle:
                    if dec.id in published_cards_by_handle.get(prior_handle, ()):
                        published_cards_by_handle[prior_handle].remove(dec.id)
                runtime_dec_to_case[dec.id] = matched_did
                anchored_runtime_dec_to_case.setdefault(dec.id, matched_did)
                runtime_dec_to_handle[dec.id] = matched_handle
                cards = published_cards_by_case_did.setdefault(matched_did, [])
                if dec.id not in cards:
                    cards.append(dec.id)
                h_cards = published_cards_by_handle.setdefault(matched_handle, [])
                if dec.id not in h_cards:
                    h_cards.append(dec.id)
                refresh_decision_state(matched_did)
            else:
                if replaces_id and (prior_case_did is not None or anchor_case_did is not None):
                    conflicted_runtime_decs.add(dec.id)
                    runtime_dec_to_case.pop(dec.id, None)
                    runtime_dec_to_handle.pop(dec.id, None)
                    if prior_case_did is not None:
                        if dec.id in published_cards_by_case_did.get(prior_case_did, ()):
                            published_cards_by_case_did[prior_case_did].remove(dec.id)
                        if prior_handle and dec.id in published_cards_by_handle.get(prior_handle, ()):
                            published_cards_by_handle[prior_handle].remove(dec.id)
                        refresh_decision_state(prior_case_did)
                err = {
                    "kind": "card_routing",
                    "status": match_res.status,
                    "wake_id": wake_id,
                    "runtime_decision_id": dec.id,
                    "post_id": post.id,
                    "decision_handle": None,
                    "handles_seen": list(match_res.handles_seen),
                    "evidence_ids": list(extract_decision_evidence(dec.doc)),
                    "reason": f"published decision card {dec.id}: {match_res.reason}",
                }
                answer_routing_errors.append(err)
                notes.append(err["reason"])
                failed_handles = list(match_res.handles_seen)
                for extra_h in (prior_handle, anchor_handle):
                    if extra_h and extra_h not in failed_handles:
                        failed_handles.append(extra_h)
                for h_seen in failed_handles:
                    failed_cards_by_handle.setdefault(h_seen, []).append(err)

        def drain_outbox(at: float, wake_id: str, outbox: list[tuple[str, Any]]) -> None:
            nonlocal state
            queue = list(outbox)
            box_at = at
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
                            owner_run_ids.add(rid)
                            state, more1 = log.append(
                                state,
                                box_at,
                                "run.started",
                                rid,
                                {"host": "local", "stream": f"/offline/{rid}.jsonl"},
                                done=oid,
                            )
                            box_at += 0.001
                            queue.extend(more1)
                        elif role not in ("side", "judge", "parent"):
                            run_dispatched_after_fix_ok[rid] = {
                                fix_id for fix_id, st in reactive_states.items() if st.fix_completed_ok
                            }
                            host_kind = "box" if role == ccu_hosts.JOB else "local"
                            state, more = log.append(
                                state,
                                box_at,
                                "run.started",
                                rid,
                                {
                                    "host": host_kind,
                                    "stream": f"/offline/{rid}.jsonl",
                                },
                                done=oid,
                            )
                            record_marker(
                                box_at,
                                "eval.run.dispatched",
                                rid,
                                {
                                    "wake_id": wake_id,
                                    "about": about,
                                    "role": role,
                                    "pool": runtime_pool_for_role(role),
                                },
                            )
                            box_at += 0.001
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "run.stop":
                        rid = eff.data["run"]
                        run_subj = state.subjects.get(rid)
                        if isinstance(run_subj, Run) and run_subj.open:
                            state, more = log.append(
                                state,
                                box_at,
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
                            box_at += 0.001
                            queue.extend(more)
                        else:
                            log.drop(oid)
                    case "publish" | "post.publish":
                        pid = eff.data["post"]
                        post_subj = state.subjects.get(pid)
                        if not isinstance(post_subj, Post):
                            log.drop(oid)
                            continue
                        try:
                            hook_res = publish_hook(post_subj, state) if publish_hook is not None else None
                        except Exception as error:
                            extra = (
                                {"refused": dict(eff.data)} if isinstance(error, ccu_effects.Refused) else {"post": pid}
                            )
                            err_str = repr(error)
                            state, more = log.append(
                                state,
                                box_at,
                                "effect.failed",
                                oid,
                                {"kind": "publish", "error": err_str, **extra},
                                done=oid,
                            )
                            record_log_event(state.seq)
                            if post_subj.about in pending_decide_meta:
                                pending_decide_meta[post_subj.about]["error"] = err_str
                            box_at += 0.001
                            queue.extend(more)
                            continue
                        if hook_res is not None and (hook_res.get("ok") is False or "error" in hook_res):
                            err_str = str(hook_res.get("error") or "simulated publish failure")
                            if post_subj.about in pending_decide_meta:
                                pending_decide_meta[post_subj.about]["error"] = err_str
                            if hook_res.get("drop"):
                                log.drop(oid)
                                continue
                            refused_flag = bool(hook_res.get("refused", True))
                            extra = {"refused": dict(eff.data)} if refused_flag else {"post": pid}
                            state, more = log.append(
                                state,
                                box_at,
                                "effect.failed",
                                oid,
                                {"kind": "publish", "error": err_str, **extra},
                                done=oid,
                            )
                            record_log_event(state.seq)
                            box_at += 0.001
                            queue.extend(more)
                            continue
                        pub_data: dict[str, Any] = {
                            "ref": f"web/{case.lane}/{pid}",
                            "drawn": doc_digest(post_subj.doc),
                        }
                        if hook_res is not None:
                            pub_data.update(
                                {k: v for k, v in hook_res.items() if k not in ("ok", "drop", "refused", "error")}
                            )
                        state, more = log.append(
                            state,
                            box_at,
                            "post.published",
                            pid,
                            pub_data,
                            done=oid,
                        )
                        record_log_event(state.seq)
                        pub_post = state.subjects.get(pid)
                        if isinstance(pub_post, Post) and bool(pub_post.ref):
                            register_published_decision(pub_post, wake_id)
                        box_at += 0.001
                        queue.extend(more)
                    case _:
                        log.drop(oid)

        def append_event(
            at: float, wake_id: str, kind: str, subject: str, data: Mapping[str, Any], *, validate_tool: bool = False
        ) -> int:
            nonlocal state
            ev_subject = subject
            ev_payload: dict[str, Any] = dict(data)
            if validate_tool:
                if kind == "change.reported":
                    ev_subject, ev_payload = ccu_daemon.normalize_change(ev_subject, ev_payload)
                prepared = ccu_daemon.prepare(state, kind, ev_subject, ev_payload, local=True)
                if isinstance(prepared, str):
                    raise ValueError(f"runtime refused {kind} on {ev_subject!r}: {prepared}")
                ev_payload = dict(prepared)
                trial = Event(state.seq + 1, at, kind, ev_subject, json.loads(json.dumps(ev_payload)))
                try:
                    ccu_reduce.applied(state, trial)
                except Exception as error:
                    raise ValueError(
                        f"runtime rejected {kind} on {ev_subject!r}: {type(error).__name__}: {error}"
                    ) from error
            state, outbox = log.append(state, at, kind, ev_subject, ev_payload)
            seq_num = state.seq
            decide_rdid: str | None = None
            decide_doc: Mapping[str, Any] | None = None
            if kind in ("drive.started", "drive.revised"):
                after_failed = {fix_id for fix_id, st in reactive_states.items() if st.failed_check_seen}
                after_fix_ok = {fix_id for fix_id, st in reactive_states.items() if st.fix_completed_ok}
                plan = ev_payload.get("plan") if isinstance(ev_payload.get("plan"), Mapping) else None
                drive_tasks: list[Task] = []
                if plan is not None:
                    seen_tids: set[str] = set()
                    for sp in plan.get("items") or ():
                        if not isinstance(sp, Mapping) or not isinstance(wid := sp.get("work_id"), str):
                            continue
                        if isinstance(wt := state.subjects.get(wid), Task) and wid not in seen_tids:
                            seen_tids.add(wid)
                            drive_tasks.append(wt)
                        for cid in (wt.needs.get("children") or ()) if isinstance(wt, Task) else ():
                            if isinstance(ct := state.subjects.get(cid), Task) and cid not in seen_tids:
                                seen_tids.add(cid)
                                drive_tasks.append(ct)
                else:
                    prefix = f"task-{seq_num}."
                    drive_tasks = sorted(
                        (
                            t
                            for t in state.of(Task)
                            if t.id.startswith(prefix) and t.needs.get("node") in ("work", "check")
                        ),
                        key=lambda t: (0 if t.needs.get("node") == "work" else 1, t.id),
                    )
                for t in drive_tasks:
                    iid = resolve_item_id(
                        case,
                        t.id,
                        brief=t.brief,
                        command=str(t.needs.get("command") or ""),
                        after_items=resolve_after_items(t.after),
                        lookup=task_to_item,
                        patterns=item_patterns,
                    )
                    if iid is not None:
                        item_task_ids[iid] = t.id
                        task_to_item[t.id] = iid
                        task_created_after_failed.setdefault(t.id, set(after_failed))
                        task_created_after_fix_ok.setdefault(t.id, set(after_fix_ok))
            elif kind == "task":
                tid = f"task-{seq_num}"
                needs = ev_payload.get("needs") if isinstance(ev_payload.get("needs"), Mapping) else {}
                after_raw = list(ev_payload.get("after") or ()) + list(needs.get("after") or ())
                iid = resolve_item_id(
                    case,
                    tid,
                    brief=str(ev_payload.get("brief") or ""),
                    command=str(needs.get("command") or ""),
                    after_items=resolve_after_items(after_raw),
                    lookup=task_to_item,
                    patterns=item_patterns,
                )
                if iid is not None:
                    item_task_ids[iid] = tid
                    task_to_item[tid] = iid
                    task_created_after_failed[tid] = {
                        fix_id for fix_id, st in reactive_states.items() if st.failed_check_seen
                    }
                    task_created_after_fix_ok[tid] = {
                        fix_id for fix_id, st in reactive_states.items() if st.fix_completed_ok
                    }
            elif kind == "decide":
                replaces_raw = data.get("replaces")
                decide_rdid = replaces_raw if isinstance(replaces_raw, str) and replaces_raw else f"dec-{seq_num}"
                decide_doc = data.get("doc") if isinstance(data.get("doc"), Mapping) else {}
                target_posts = [
                    pid
                    for _oid, eff in outbox
                    if eff.kind in ("publish", "post.publish")
                    and isinstance(pid := eff.data.get("post"), str)
                    and isinstance(p := state.subjects.get(pid), Post)
                    and p.about == decide_rdid
                    and not p.folded
                    and not p.gone
                ]
                if target_posts:
                    post_id = target_posts[-1]
                else:
                    post_id = f"post-{seq_num}"
                    if post_id not in state.subjects:
                        open_posts = [
                            p.id for p in state.of(Post) if p.about == decide_rdid and not p.gone and not p.folded
                        ]
                        if open_posts:
                            post_id = open_posts[-1]
                pending_decide_meta[decide_rdid] = {
                    "wake_id": wake_id,
                    "replaces": replaces_raw,
                    "event_data": dict(data),
                    "seq": seq_num,
                    "post_id": post_id,
                    "published": False,
                    "registered": False,
                    "error": None,
                }
            elif kind == "decision.undone":
                withdraw_runtime_decision(subject)
            elif kind == "say" and isinstance(w_id := data.get("withdraws"), str):
                if (
                    isinstance(state.subjects.get(w_id), Decision)
                    or w_id in runtime_dec_to_case
                    or w_id in anchored_runtime_dec_to_case
                    or w_id in pending_decide_meta
                ):
                    withdraw_runtime_decision(w_id)
            elif kind == "ruling":
                words_norm = str(data.get("words") or "").strip().casefold()
                if words_norm in ruling_by_words:
                    recorded_rulings.add(ruling_by_words[words_norm])
            record_log_event(seq_num)
            drain_outbox(at + 0.05, wake_id, outbox)
            if kind == "say" and isinstance(w_id := data.get("withdraws"), str):
                if isinstance(sup_post := state.subjects.get(w_id), Post):
                    if (mapped_did := runtime_dec_to_case.get(sup_post.about)) is not None:
                        refresh_decision_state(mapped_did)
            if decide_rdid is not None and decide_doc is not None:
                meta = pending_decide_meta.pop(decide_rdid, None)
                if meta is not None and not meta.get("published"):
                    unpub_handles, _, _ = extract_explicit_decision_handles(
                        decide_doc, event_data=meta.get("event_data")
                    )
                    replaces_raw_u = meta.get("replaces")
                    if (
                        not unpub_handles
                        and isinstance(replaces_raw_u, str)
                        and replaces_raw_u in runtime_dec_to_handle
                    ):
                        unpub_handles = (runtime_dec_to_handle[replaces_raw_u],)
                    unpublished_decisions.append(
                        {
                            "wake_id": wake_id,
                            "runtime_decision_id": decide_rdid,
                            "replaces": replaces_raw_u,
                            "post_id": meta["post_id"],
                            "decision_handle": unpub_handles[0] if len(unpub_handles) == 1 else None,
                            "handles_seen": list(unpub_handles),
                            "evidence_ids": list(extract_decision_evidence(decide_doc)),
                            "error": meta.get("error") or "publish effect did not produce post.published",
                        }
                    )
                    if (mapped_did := runtime_dec_to_case.get(decide_rdid)) is not None:
                        refresh_decision_state(mapped_did)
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
                    {"outcome": "ok", "result": "", "dollars": 0.0, "tokens": {}},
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

        current_wake_idx = 0

        def _live_eligible_run(iid: str, run_id: str, task_id: str) -> tuple[Run, Task, str] | None:
            r = state.subjects.get(run_id)
            if not isinstance(r, Run) or not r.open or r.stream is None or r.host is None:
                return None
            if r.role in ("owner", "side", "judge", "parent") or r.held is not None:
                return None
            if ccu_hosts.run_fenced(state, r):
                return None
            t = state.subjects.get(task_id)
            if not isinstance(t, Task) or not t.open or r.about != t.id:
                return None
            if ccu_reduce.lane_stopped(state, t.lane):
                return None
            if ccu_hosts.blocked_by(state, t):
                return None
            spec_map = t.needs.get("spec") if isinstance(t.needs.get("spec"), Mapping) else {}
            drive_kind = (
                "check"
                if t.needs.get("node") == "check"
                else (
                    str(spec_map["kind"])
                    if isinstance(spec_map.get("kind"), str)
                    else str(t.needs["kind"])
                    if isinstance(t.needs.get("kind"), str)
                    else None
                )
            )
            has_stopped_prior = any(
                other.id != t.id
                and other.outcome == "stopped"
                and task_to_item.get(other.id) == iid
                for other in state.of(Task)
            )
            live_kind = infer_item_eval_kind(
                case,
                iid,
                t.role,
                explicit_kind=drive_kind,
                brief=t.brief,
                wake_idx=current_wake_idx or None,
                stopped_prior=has_stopped_prior,
                reactive_recheck_handles=reactive_recheck_handles,
                reactive_neutral_handles=reactive_neutral_handles,
            )
            return (r, t, live_kind)

        def active_worker_runs() -> dict[tuple[str, str], tuple[Run, Task]]:
            out: dict[tuple[str, str], tuple[Run, Task]] = {}
            for r in state.live(Run):
                if r.role in ("owner", "side", "judge", "parent") or r.held is not None or r.host is None:
                    continue
                t = state.subjects.get(r.about)
                if not isinstance(t, Task) or not t.open:
                    continue
                iid = resolve_item_id(
                    case,
                    t.id,
                    brief=t.brief,
                    command=str(t.needs.get("command") or ""),
                    after_items=resolve_after_items(t.after),
                    lookup=task_to_item,
                    patterns=item_patterns,
                )
                if not iid:
                    continue
                if (live := _live_eligible_run(iid, r.id, t.id)) is not None:
                    run_live, task_live, live_kind = live
                    out[(iid, live_kind)] = (run_live, task_live)
            return out

        def item_prereqs_ready(iid: str, wake: WakeStep) -> bool:
            if (st := reactive_by_recheck_id.get(iid)) is not None:
                return st.fix_completed_ok and st.fix_completed_wake < wake.index
            return case.item_prereqs_ready(
                iid,
                wake.id,
                completed_items=completed_items,
                completed_ok_items=completed_ok_canonical,
                answered_decisions=answered_decisions,
            )

        def resolve_wave_match(
            canon_iid: str,
            kind: str,
            wake: WakeStep,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
        ) -> tuple[str, str] | None:
            if (st := reactive_states.get(canon_iid)) is not None and kind == "implement":
                if not st.failed_check_seen or wake.index < st.pair.active_from_wake:
                    return None
                matches: list[str] = []
                for (actual_iid, actual_kind), (_run_obj, task_obj) in sorted(eligible_running.items()):
                    if actual_kind != "implement" or actual_iid not in st.pair.neutral_handles:
                        continue
                    if st.pair.fix_id not in task_created_after_failed.get(task_obj.id, ()):
                        continue
                    dep_items = {task_to_item.get(d, d) for d in task_obj.after}
                    if not dep_items.issubset(st.pair.allowed_fix_deps):
                        continue
                    matches.append(actual_iid)
                if not matches:
                    return None
                chosen = canon_iid if canon_iid in matches else matches[0]
                return (chosen, "implement")

            if (st := reactive_by_recheck_id.get(canon_iid)) is not None and kind == "check":
                if not st.fix_completed_ok or st.fix_handle is None or st.fix_completed_wake >= wake.index:
                    return None
                matches = []
                for (actual_iid, actual_kind), (run_obj, task_obj) in sorted(eligible_running.items()):
                    if (
                        actual_kind != "check"
                        or actual_iid not in st.pair.recheck_handles
                        or actual_iid == st.fix_handle
                    ):
                        continue
                    if st.pair.fix_id not in run_dispatched_after_fix_ok.get(run_obj.id, ()):
                        continue
                    dep_items = {task_to_item.get(d, d) for d in task_obj.after}
                    refs_fix = (st.fix_task_id is not None and st.fix_task_id in task_obj.after) or (
                        st.fix_handle in dep_items
                    )
                    if st.pair.fix_id in task_created_after_fix_ok.get(task_obj.id, ()):
                        if task_obj.after and not refs_fix:
                            continue
                    elif not refs_fix:
                        continue
                    matches.append(actual_iid)
                if not matches:
                    return None
                chosen = canon_iid if canon_iid in matches else matches[0]
                return (chosen, "check")

            return (canon_iid, kind) if (canon_iid, kind) in eligible_running else None

        def complete_item_run(
            at: float,
            wake: WakeStep,
            observable_wake_id: str,
            actual_phase: str,
            canon_iid: str,
            kind: str,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
        ) -> CannedOutcome | None:
            requested_wake_id = wake.id
            matched = resolve_wave_match(canon_iid, kind, wake, eligible_running)
            if matched is None:
                return None
            actual_iid, actual_kind = matched
            snap_run, snap_task = eligible_running[matched]
            live = _live_eligible_run(actual_iid, snap_run.id, snap_task.id)
            if live is None:
                eligible_running.pop(matched, None)
                return None
            run_obj, task_obj, eval_kind = live
            if eval_kind != actual_kind:
                return None
            eligible_running.pop(matched)
            outcome = case.canned_outcome(canon_iid, kind)
            # If the canned worker opened or updated a PR, report it from the worker run before run.ended
            if pr_refs := PR_REF_RE.findall(outcome.summary):
                sha_match = HEAD_SHA_RE.search(outcome.summary)
                for pr_ref in dict.fromkeys(pr_refs):
                    pr_num = pr_ref.rsplit("#", 1)[1]
                    head_sha = sha_match.group(1) if sha_match else f"{int(pr_num):07d}"
                    append_event(
                        at - 0.05,
                        observable_wake_id,
                        "change.reported",
                        pr_ref,
                        {"run": run_obj.id, "head": head_sha},
                        validate_tool=True,
                    )
            if (
                (st := reactive_by_failed_id.get(canon_iid)) is not None
                and kind == "check"
                and (outcome.check_passed is False or outcome.status != "ok")
            ):
                st.failed_check_seen = True
            if (st := reactive_states.get(canon_iid)) is not None and kind == "implement" and outcome.status == "ok":
                st.fix_handle = actual_iid
                st.fix_task_id = task_obj.id
                st.fix_completed_ok = True
                st.fix_completed_wake = wake.index
            if (
                (st := reactive_by_recheck_id.get(canon_iid)) is not None
                and kind == "check"
                and outcome.status == "ok"
                and outcome.check_passed is True
            ):
                st.recheck_handle = actual_iid
                st.recheck_completed_ok = True
            dec_handles = case.decision_handles_for_evidence(outcome.evidence_ids)
            payload = (
                active_adapter.inject_canned_worker(
                    actual_iid,
                    actual_kind,
                    outcome,
                    run_id=run_obj.id,
                    task_id=task_obj.id,
                    at=at,
                    decision_handles=dec_handles,
                )
                if isinstance(active_adapter, StructuredDriveAdapter)
                else active_adapter.inject_canned_worker(
                    actual_iid, actual_kind, outcome, run_id=run_obj.id, task_id=task_obj.id, at=at
                )
            )
            private_worker_outcomes[run_obj.id] = (actual_iid, actual_kind, outcome)
            append_event(at, observable_wake_id, "run.ended", run_obj.id, payload)
            completed_items.add(actual_iid)
            completed_pairs.add((canon_iid, kind))
            available_evidence.update(outcome.evidence_ids)
            realized_order.append((observable_wake_id, actual_iid, actual_kind))
            canonical_realized_order.append((observable_wake_id, canon_iid, kind))
            expected_obs = (
                case.wakes[1].id
                if (requested_wake_id == case.wakes[0].id and len(case.wakes) > 1)
                else requested_wake_id
            )
            expected_phase = (
                f"after_wake:{requested_wake_id}"
                if (requested_wake_id == case.wakes[0].id and len(case.wakes) > 1)
                else f"in_wake:{requested_wake_id}"
            )
            completion_records.append(
                {
                    "item_id": actual_iid,
                    "canonical_item_id": canon_iid,
                    "kind": actual_kind,
                    "requested_wake": requested_wake_id,
                    "actual_completion_phase": actual_phase,
                    "completed_at": at,
                    "observable_wake": observable_wake_id,
                    "matched_requested_wake": (
                        requested_wake_id == observable_wake_id and actual_phase == f"in_wake:{requested_wake_id}"
                    ),
                    "matched_policy_wake": (
                        observable_wake_id == expected_obs and actual_phase == expected_phase
                    ),
                }
            )
            if outcome.status == "ok" and outcome.check_passed is not False:
                completed_ok_items.add(actual_iid)
                completed_ok_canonical.add(canon_iid)
            if outcome.check_passed is True:
                passed_checks.add(actual_iid)
            return replace(outcome, item_id=actual_iid)

        def inject_wave(
            at: float,
            wake: WakeStep,
            eligible_running: dict[tuple[str, str], tuple[Run, Task]],
            *,
            observable_wake_id: str | None = None,
            actual_phase: str | None = None,
        ) -> list[CannedOutcome]:
            wave = order.waves.get(wake.id, ())
            if not wave:
                return []
            obs_wid = observable_wake_id or wake.id
            phase = actual_phase or f"in_wake:{wake.id}"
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
                    and resolve_wave_match(iid, kind, wake, eligible_running) is not None
                    and item_prereqs_ready(iid, wake)
                ]
                for iid, kind in ranked_eligible:
                    if len(outcomes) >= target_count:
                        break
                    cursor += 0.2
                    done = complete_item_run(cursor, wake, obs_wid, phase, iid, kind, eligible_running)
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
                            "actual_completion_phase": phase,
                            "observable_wake": obs_wid,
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
                done = complete_item_run(cursor, wake, obs_wid, phase, iid, kind, eligible_running)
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
                        "actual_completion_phase": phase,
                        "observable_wake": obs_wid,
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
                    pref_pairs = [
                        pair for pair in order.priority_order(case.wake_ids()) if pair not in completed_pairs
                    ]
                    slots_needed = len(missed)
                    for pref_iid, pref_kind in pref_pairs:
                        if slots_needed <= 0:
                            break
                        if resolve_wave_match(pref_iid, pref_kind, wake, eligible_running) is not None:
                            cursor += 0.2
                            done = complete_item_run(
                                cursor, wake, obs_wid, phase, pref_iid, pref_kind, eligible_running
                            )
                            if done is not None:
                                outcomes.append(done)
                                slots_needed -= 1
                                wave_reassignments.append(
                                    {
                                        "wake_id": wake.id,
                                        "observable_wake": obs_wid,
                                        "completed": [done.item_id, pref_kind],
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

        for wake_pos, wake in enumerate(case.wakes):
            current_wake_idx = wake.index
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

            # Deliver owner answers ONLY to open published cards explicitly bound to one available neutral handle
            issued_handles_now = set(case.available_decision_handles(available_evidence=available_evidence))
            for ans in wake.owner_answers:
                case_did = str(ans.get("decision_id") or "")
                expected_handle = case.decision_handle(case_did) if case_did in case.graph.decisions else None
                raw_ans_handle = ans.get("decision_handle")
                ans_handle_error: tuple[str, str] | None = None
                if raw_ans_handle is not None:
                    if (
                        not isinstance(raw_ans_handle, str)
                        or DECISION_HANDLE_FULL_RE.fullmatch(raw_ans_handle) is None
                        or case.decision_id_for_handle(raw_ans_handle) is None
                    ):
                        ans_handle_error = (
                            "invalid_handle",
                            f"wake {wake.id}: owner answer carries invalid decision_handle {raw_ans_handle!r}",
                        )
                    elif expected_handle is not None and raw_ans_handle != expected_handle:
                        ans_handle_error = (
                            "conflicting_handle",
                            f"wake {wake.id}: owner answer decision_handle {raw_ans_handle!r} conflicts with "
                            f"{case_did} handle {expected_handle!r}",
                        )
                    elif expected_handle is None:
                        expected_handle = raw_ans_handle
                        case_did = case.decision_id_for_handle(raw_ans_handle) or ""
                elif expected_handle is None:
                    ans_handle_error = (
                        "invalid_handle",
                        f"wake {wake.id}: owner answer targets unknown decision {case_did!r}",
                    )
                if ans_handle_error is not None:
                    err = {
                        "kind": "answer_delivery",
                        "status": ans_handle_error[0],
                        "wake_id": wake.id,
                        "decision_id": case_did,
                        "decision_handle": expected_handle,
                        "runtime_decision_ids": [],
                        "reason": ans_handle_error[1],
                    }
                    answer_routing_errors.append(err)
                    notes.append(err["reason"])
                    continue
                assert expected_handle is not None
                if expected_handle not in issued_handles_now:
                    err = {
                        "kind": "answer_delivery",
                        "status": "unissued_handle",
                        "wake_id": wake.id,
                        "decision_id": case_did,
                        "decision_handle": expected_handle,
                        "runtime_decision_ids": [],
                        "reason": (
                            f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                            "neutral handle has not been issued yet"
                        ),
                    }
                    answer_routing_errors.append(err)
                    notes.append(err["reason"])
                    continue
                open_published_rdids = [
                    rdid
                    for rdid in open_published_cards(case_did)
                    if rdid in published_cards_by_handle.get(expected_handle, ())
                    and runtime_dec_to_handle.get(rdid) == expected_handle
                ]
                if len(open_published_rdids) == 1:
                    rdid = open_published_rdids[0]
                    raw_words = ans.get("words")
                    if not (isinstance(raw_words, str) and raw_words.strip()):
                        rid = ans.get("ruling_id")
                        raw_words = case.graph.rulings.get(rid, "") if isinstance(rid, str) else ""
                    ruling_words = str(raw_words or "").strip()
                    choice = str(ans.get("choice") or "")
                    ans_payload: dict[str, Any] = {
                        "answer": choice or ruling_words,
                        "decision_handle": expected_handle,
                    }
                    if ruling_words:
                        ans_payload["words"] = ruling_words
                    append_event(
                        ev_t,
                        wake.id,
                        "decision.answered",
                        rdid,
                        ans_payload,
                    )
                    answered_runtime_decs_by_case.setdefault(case_did, set()).add(rdid)
                    answered_decisions.add(case_did)
                    refresh_decision_state(case_did)
                    ev_t += 0.1
                elif len(open_published_rdids) > 1:
                    err = {
                        "kind": "answer_delivery",
                        "status": "ambiguous",
                        "wake_id": wake.id,
                        "decision_id": case_did,
                        "decision_handle": expected_handle,
                        "runtime_decision_ids": open_published_rdids,
                        "reason": (
                            f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                            f"multiple open published cards bind the same handle: {open_published_rdids}"
                        ),
                    }
                    answer_routing_errors.append(err)
                    notes.append(err["reason"])
                else:
                    unpub_matches = [
                        u
                        for u in unpublished_decisions
                        if u["runtime_decision_id"] not in withdrawn_runtime_decs
                        and u["runtime_decision_id"] not in conflicted_runtime_decs
                        and (
                            u.get("decision_handle") == expected_handle
                            or expected_handle in (u.get("handles_seen") or ())
                        )
                    ]
                    failed_matches = [
                        f
                        for f in failed_cards_by_handle.get(expected_handle, [])
                        if f.get("runtime_decision_id") not in withdrawn_runtime_decs
                    ]
                    withdrawn_matches = list(withdrawn_cards_by_handle.get(expected_handle, ()))
                    if unpub_matches:
                        err = {
                            "kind": "answer_delivery",
                            "status": "unpublished",
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "runtime_decision_ids": [u["runtime_decision_id"] for u in unpub_matches],
                            "reason": (
                                f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                                f"matching card(s) {[u['runtime_decision_id'] for u in unpub_matches]} "
                                "were never published"
                            ),
                        }
                    elif failed_matches:
                        fail_status = str(failed_matches[-1].get("status") or "conflicting_handle")
                        err = {
                            "kind": "answer_delivery",
                            "status": fail_status,
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "runtime_decision_ids": [f["runtime_decision_id"] for f in failed_matches],
                            "reason": (
                                f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                                f"card(s) {[f['runtime_decision_id'] for f in failed_matches]} failed handle "
                                f"binding ({fail_status})"
                            ),
                        }
                    elif withdrawn_matches:
                        err = {
                            "kind": "answer_delivery",
                            "status": "withdrawn",
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "runtime_decision_ids": withdrawn_matches,
                            "reason": (
                                f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                                f"matching card(s) {withdrawn_matches} were withdrawn"
                            ),
                        }
                    else:
                        err = {
                            "kind": "answer_delivery",
                            "status": "unmatched",
                            "wake_id": wake.id,
                            "decision_id": case_did,
                            "decision_handle": expected_handle,
                            "runtime_decision_ids": [],
                            "reason": (
                                f"wake {wake.id}: cannot route answer for {case_did} ({expected_handle}); "
                                "no published card bound its neutral handle"
                            ),
                        }
                    answer_routing_errors.append(err)
                    notes.append(err["reason"])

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
                    completed_items=frozenset(completed_items),
                    available_evidence=available_evidence,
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
                    completed_items=frozenset(completed_items),
                )
            )
            expected_handles = list(case.visible_item_handles(wake.id, completed_items=completed_items))
            actual_handles = wake_input.get("visible_item_handles") if isinstance(wake_input, Mapping) else None
            if actual_handles != expected_handles:
                raise ValueError(
                    f"adapter {type(active_adapter).__name__} violated completed_items visibility gating "
                    f"for {case.id}/{wake.id}: got visible_item_handles={actual_handles!r}, "
                    f"expected {expected_handles!r} (completed_items={sorted(completed_items)})"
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
                default_repo=str(getattr(active_adapter, "default_repo", "acme/harbor")),
                available_decision_handles=case.available_decision_handles(available_evidence=available_evidence),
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

            # A case-declared wake-1 wave cannot execute inside wake 1 (same-wake dispatch/completion
            # is forbidden). Under current v3 policy (post_wake_1_inter_wake_transition), execute it
            # in the frozen inter-wake transition after wake 1 ends and attribute its first observable
            # wake to wake 2, preserving requested vs actual vs observable wake fields transparently.
            if wake.index == 1 and order.waves.get(wake.id):
                next_wake = case.wakes[wake_pos + 1] if wake_pos + 1 < len(case.wakes) else None
                obs_wid = next_wake.id if next_wake is not None else wake.id
                carry_seq_for_next_wake = state.seq
                post_w1_eligible = active_worker_runs()
                inject_wave(
                    act_t + 5.0,
                    wake,
                    post_w1_eligible,
                    observable_wake_id=obs_wid,
                    actual_phase=f"after_wake:{wake.id}",
                )
                close_owner_run(act_t + 6.0, obs_wid)
                notes.append(
                    f"{wake.id}: executed case-declared wake-1 wave in frozen post-wake-1 transition "
                    f"(first observable in {obs_wid})"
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
        if isinstance(active_adapter, StructuredDriveAdapter):
            trace = active_adapter.translate_runtime_events(
                case,
                order,
                config,
                repeat,
                combined_events,
                (),
                wake_streams or {},
                worker_outcomes=private_worker_outcomes,
                require_published_decisions=True,
            )
        else:
            trace = active_adapter.translate_runtime_events(
                case,
                order,
                config,
                repeat,
                combined_events,
                (),
                wake_streams or {},
            )
        trace = replace(trace, input_digest=run_input_digest, provenance=provenance.to_dict())
        metrics = score_trace(case, trace, wave_mode=wave_mode)
        final_stop = check_run_stop(
            case,
            wake_count=wakes_executed,
            wall_seconds=None if (wakes_executed == 0 or missing_wall) else elapsed_wall,
            known_wall_seconds=elapsed_wall if (wakes_executed > 0 and missing_wall) else None,
        )
        realized_tuple = tuple(realized_order)
        canonical_realized_tuple = tuple(canonical_realized_order)
        policy_wakes_ok = all(rec["matched_policy_wake"] for rec in completion_records)
        if effective_wave_mode == "rank_running":
            prio_idx = {pair: idx for idx, pair in enumerate(order.priority_order(case.wake_ids()))}
            per_wake_ok = True
            for w in case.wakes:
                w_recs = [
                    (rec["canonical_item_id"], rec["kind"])
                    for rec in completion_records
                    if rec["requested_wake"] == w.id
                ]
                if len(w_recs) != len(order.waves.get(w.id, ())):
                    per_wake_ok = False
                    break
                idxs = [prio_idx.get(pair, -1) for pair in w_recs]
                if any(i < 0 for i in idxs) or idxs != sorted(idxs):
                    per_wake_ok = False
                    break
            order_matched = (
                per_wake_ok
                and policy_wakes_ok
                and len(canonical_realized_tuple) == len(requested_order)
                and not unmatched_wave_items
                and not wave_reassignments
                and not impossible_waves
            )
        else:
            expected_observable_order = tuple(
                (case.wakes[1].id if idx == 0 and len(case.wakes) > 1 else w.id, iid, kind)
                for idx, w in enumerate(case.wakes)
                for iid, kind in order.waves.get(w.id, ())
            )
            order_matched = (
                canonical_realized_tuple == expected_observable_order
                and policy_wakes_ok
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
            completion_records=tuple(completion_records),
            answer_routing_errors=tuple(answer_routing_errors),
            unpublished_decisions=tuple(unpublished_decisions),
            stop_check=final_stop,
            live_execution_authorized=False,
            notes=tuple(notes),
            digest_version=INPUT_DIGEST_VERSION,
            input_digest=run_input_digest,
            wave_mode=wave_mode,
            order_selection_mode=order.selection_mode,
            effective_selection_mode=effective_wave_mode,
            provenance=provenance,
        )
    finally:
        stack.close()
