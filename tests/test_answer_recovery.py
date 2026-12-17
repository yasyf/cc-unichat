from __future__ import annotations

import json
import subprocess
from pathlib import Path

FIXTURE = Path(__file__).parent / "fixtures" / "answer-recovery-fixture.mjs"


def test_rebuild_answer_recovery_across_manual_reload_for_both_observed_disconnects() -> None:
    proc = subprocess.run(["bun", str(FIXTURE)], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    before_save = got["dropBeforeSave"]
    assert before_save["initialCanPick"] is True
    assert before_save["persistedBeforeSend"] == {
        "key": "key-before-1",
        "label": "Keep current window",
        "driveId": "drive-harbor",
        "decisionId": "dec-rollout",
    }
    assert before_save["afterDrop"]["phase"] == "unknown"
    assert before_save["afterDrop"]["canPick"] is False
    assert before_save["afterDrop"]["canRecheck"] is True
    assert before_save["writesAfterDrop"] == 0

    assert before_save["onReloadBeforeRestore"]["pendingKey"] == "key-before-1"
    assert before_save["onReloadBeforeRestore"]["canPick"] is False
    assert before_save["onReloadBeforeRestore"]["canRecheck"] is True
    assert before_save["blockedPickOnReload"]["blocked"] is True
    assert before_save["afterOpenView"]["canPick"] is False

    assert before_save["afterUnknownRestore"]["phase"] == "unknown"
    assert before_save["afterUnknownRestore"]["canPick"] is False
    assert before_save["afterUnknownRestore"]["canRecheck"] is True

    assert before_save["afterPendingRecheck"]["phase"] == "pending"
    assert before_save["afterPendingRecheck"]["canPick"] is False
    assert before_save["afterPendingRecheck"]["canRecheck"] is True

    assert before_save["afterUnauthoritativeAbsent"]["phase"] == "unknown"
    assert before_save["afterUnauthoritativeAbsent"]["canPick"] is False
    assert before_save["writesBeforeAuthoritativeAbsent"] == 0

    assert before_save["afterAuthoritativeAbsent"]["phase"] == "idle"
    assert before_save["afterAuthoritativeAbsent"]["canPick"] is True
    assert before_save["afterAuthoritativeAbsent"]["pendingKey"] is None
    assert before_save["writesBeforeUserFreshPick"] == 0
    assert before_save["storageAfterAbsent"] is None
    assert [c["key"] for c in before_save["statusCalls"]] == ["key-before-1"] * 4

    assert before_save["afterFreshPick"]["phase"] == "recorded"
    assert before_save["afterFreshPick"]["recordedAnswer"] == "Move to weekend"
    assert before_save["afterFreshPick"]["canPick"] is False
    assert before_save["writesAfterFreshPick"] == 1

    saved = got["savedBeforeReply"]
    assert saved["persistedBeforeSend"] == {
        "key": "key-saved-1",
        "label": "Keep current window",
        "driveId": "drive-harbor",
        "decisionId": "dec-rollout",
    }
    assert saved["afterDrop"]["phase"] == "unknown"
    assert saved["afterDrop"]["canPick"] is False
    assert saved["writesAfterDrop"] == 1

    assert saved["onReloadBeforeRestore"]["pendingKey"] == "key-saved-1"
    assert saved["onReloadBeforeRestore"]["canPick"] is False
    assert saved["blockedPickOnReload"]["blocked"] is True
    assert saved["afterUnknownRestore"]["phase"] == "unknown"
    assert saved["afterUnknownRestore"]["canPick"] is False
    assert saved["afterUnknownRestore"]["canRecheck"] is True

    assert saved["afterRecordedRecheck"]["phase"] == "recorded"
    assert saved["afterRecordedRecheck"]["recordedAnswer"] == "Keep current window"
    assert saved["afterRecordedRecheck"]["canPick"] is False
    assert saved["afterRecordedRecheck"]["canRecheck"] is False
    assert saved["blockedPickAfterRecorded"]["blocked"] is True
    assert saved["writesAfterRecovery"] == 1
    assert saved["storageAfterRecorded"] is None
    assert [c["key"] for c in saved["statusCalls"]] == ["key-saved-1", "key-saved-1"]

    guards = got["guardsAndScoping"]
    assert guards["otherDecisionCanPick"] is True
    assert guards["otherDriveCanPick"] is True
    assert guards["midFlightReloadState"]["pendingKey"] == "key-guard-1"
    assert guards["midFlightReloadState"]["canPick"] is False
    assert guards["absentButClosedState"]["phase"] == "recorded"
    assert guards["absentButClosedState"]["recordedAnswer"] == "Answered in Slack"
    assert guards["absentButClosedState"]["canPick"] is False
    assert guards["writes"] == 0
