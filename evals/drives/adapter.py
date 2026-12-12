"""Explicit runtime adapter boundary between the offline drive harness and the future merged runtime.

This module intentionally does NOT implement a task scheduler, invent unmerged ``ccu`` CLI
syntax, invoke any model or judge CLI, or read credentials. It declares the exact adapter
contract that connects the runtime-independent offline pieces in ``evals/drives/`` to the
structured-drive runtime once that runtime is written, merged, installed, and tested.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from evals import run as eval_run
from evals.drives.schema import CannedOutcome, CompletionOrder, DriveCase, DriveTrace, WakeStep


@dataclass(frozen=True, slots=True)
class AdapterSeam:
    """One remaining integration seam required before running live matched drives."""

    id: str
    boundary: str
    blocked_on: str
    offline_ready: str
    adapter_responsibility: str

    def to_dict(self) -> dict[str, str]:
        return {
            "id": self.id,
            "boundary": self.boundary,
            "blocked_on": self.blocked_on,
            "offline_ready": self.offline_ready,
            "adapter_responsibility": self.adapter_responsibility,
        }


REMAINING_SEAMS: tuple[AdapterSeam, ...] = (
    AdapterSeam(
        id="wake-projection-encoding",
        boundary="DriveCase wake input -> merged runtime wake projection JSON",
        blocked_on="Merged structured-drive DAG, item-kind, check, and hold fields in cc_unichat",
        offline_ready="Declarative TOML cases, reference graphs, fixed completion orders, and input digests",
        adapter_responsibility=(
            "Translate each WakeStep and its canned worker completions into the exact JSON projection "
            "and event shape the merged runtime hands to the coordinator."
        ),
    ),
    AdapterSeam(
        id="canned-worker-injection",
        boundary="Merged runtime scheduler dispatch -> deterministic canned worker outcomes",
        blocked_on="Merged scheduler dispatch and worker completion event boundary",
        offline_ready="CannedOutcome bank keyed by (item_id, kind) and two fixed completion orders per case",
        adapter_responsibility=(
            "Intercept worker launches for graph items and emit CannedOutcome completions in the active "
            "CompletionOrder without running live worker agents or remote boxes."
        ),
    ),
    AdapterSeam(
        id="runtime-event-translation",
        boundary="Merged daemon SQLite log + stubbed ccu verbs -> canonical DriveEvent trace",
        blocked_on="Merged ccu CLI syntax (DAG dependencies, reprioritization, kind revision, holds, checks)",
        offline_ready="Canonical DriveEvent schema with explicit coordinator vs scheduler actor attribution",
        adapter_responsibility=(
            "Map merged daemon log events and parsed ccu tool calls into DriveEvent records so "
            "metrics.score_trace separates coordinator judgment from scheduler dispatch behavior."
        ),
    ),
    AdapterSeam(
        id="authorized-live-execution",
        boundary="StagedPilotPlan + RuntimeAdapter -> live Astra/Carbon/Fable runs and dual-judge scoring",
        blocked_on=(
            "Owner gate (ruling 108086): merged/installed/tested structured-drive runtime, "
            "and operator run-day spend allowance confirmation"
        ),
        offline_ready=(
            "Real evals/models.toml configs and verified provider CLI args/settings for Astra 6.3 medium "
            "(codex), Carbon high (gemini thinkingLevel=HIGH), and Fable high (claude, no advisor); "
            "StagedPilotPlan/MatchPlan, blind dual-judge packets, post-repeat-2 pairwise noise comparison"
        ),
        adapter_responsibility=(
            "Verify real provider args/settings from evals/models.toml, execute staged pilot runs "
            "(4 scripted gold checks -> 3 unscored shared-ruling smoke runs -> 12 order-a repeat-1 runs -> "
            "12 order-b repeat-2 runs, per-run stop at 2x gold wakes or 45 min) via evals/run.py against "
            "the installed runtime without smoke reuse, and feed the 24 scored DriveTraces into "
            "blind.build_blind_bundle and blind.unseal_and_compare."
        ),
    ),
)


class RuntimeAdapter(Protocol):
    """Contract connecting the merged structured-drive runtime to the offline eval harness."""

    def translate_wake_input(
        self,
        case: DriveCase,
        order: CompletionOrder,
        wake: WakeStep,
        completed_outcomes: Sequence[CannedOutcome],
    ) -> dict[str, Any]:
        """Encode one declarative wake and its canned completions for the merged runtime."""
        ...

    def inject_canned_worker(
        self,
        item_id: str,
        kind: str,
        outcome: CannedOutcome,
    ) -> Mapping[str, Any]:
        """Convert a canned worker outcome into the merged runtime's completion event payload."""
        ...

    def translate_runtime_events(
        self,
        case: DriveCase,
        order: CompletionOrder,
        config: eval_run.ModelConfig,
        repeat: int,
        raw_log_events: Sequence[Mapping[str, Any]],
        raw_stub_calls: Sequence[eval_run.StubCall],
        wake_streams: Mapping[str, eval_run.StreamMetrics],
    ) -> DriveTrace:
        """Translate merged runtime logs and stub calls into a canonical actor-attributed DriveTrace."""
        ...
