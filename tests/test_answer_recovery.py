from __future__ import annotations

import json
import subprocess
from pathlib import Path

FIXTURE = Path(__file__).parent / "fixtures" / "answer-recovery-fixture.mjs"


def test_rebuild_answer_recovery_key_status_fencing_and_hung_reconnect() -> None:
    proc = subprocess.run(["bun", str(FIXTURE)], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    drop = got["dropBeforeSave"]
    assert drop["initialCanPick"] is True
    assert drop["persistedRecords"][0] == {
        "binding": {
            "key": "key-before-1",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "answer": {"action": "pick", "option": "Keep current window"},
        "decision_version_seen": 3,
        "created_under": {"epoch": 2, "position": 10},
        "send_started": True,
    }
    assert drop["persistedRecords"][1] == {
        "binding": {
            "key": "key-before-2",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "answer": {"action": "pick", "option": "Move to weekend"},
        "decision_version_seen": 3,
        "created_under": {"epoch": 2, "position": 18},
        "send_started": True,
    }
    assert drop["afterDrop"]["phase"] == "unknown"
    assert drop["afterDrop"]["canPick"] is False
    assert drop["afterDrop"]["canRecheck"] is True
    assert drop["sendsAfterDrop"] == 1

    assert drop["onReloadBeforeRestore"]["pending"] == drop["persistedRecords"][0]
    assert drop["onReloadBeforeRestore"]["canPick"] is False
    assert drop["blockedPickOnReload"]["blocked"] is True
    assert drop["afterOpenView"]["canPick"] is False

    assert drop["afterThrowRestore"]["phase"] == "unknown"
    assert drop["afterPendingRecheck"]["phase"] == "pending"
    assert drop["afterUnfencedAbsent"]["phase"] == "unknown"
    assert drop["afterUnfencedAbsent"]["canPick"] is False
    assert drop["afterMissingInlineAbsent"]["phase"] == "unknown"
    assert drop["afterMissingInlineAbsent"]["canPick"] is False

    assert drop["afterFencedAbsent"]["phase"] == "idle"
    assert drop["afterFencedAbsent"]["canPick"] is True
    assert drop["afterFencedAbsent"]["pending"] is None
    assert drop["afterFencedAbsent"]["fence"] == {"kind": "log-cutoff", "at": 18}
    assert drop["storageAfterAbsent"] is None
    assert drop["sendsBeforeFreshPick"] == 1

    queries = drop["readQueries"]
    assert len(queries) == 5
    for q in queries[:4]:
        assert q == {
            "binding": {
                "key": "key-before-1",
                "drive_id": "drive-harbor",
                "decision_id": "dec-rollout",
            },
            "created_under": {"epoch": 2, "position": 10},
        }
    assert queries[4] == {
        "binding": {
            "key": "key-before-1",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "created_under": {"epoch": 2, "position": 10},
        "fence_if_absent": True,
    }

    assert drop["afterFreshPick"]["phase"] == "recorded"
    assert drop["afterFreshPick"]["receipt"]["answer"] == {
        "action": "pick",
        "option": "Move to weekend",
    }
    assert drop["afterFreshPick"]["canPick"] is False
    assert drop["sendsAfterFreshPick"] == 2

    saved = got["savedBeforeReply"]
    assert saved["sendCount"] == 1
    assert saved["storageAfterRecorded"] is None
    older_rec = saved["afterOlderCurrentRecorded"]
    assert older_rec["phase"] == "recorded"
    assert older_rec["receipt"]["answer"]["option"] == "Keep current window"
    assert older_rec["current"] == {
        "version": 4,
        "open": True,
        "ref": "ref-v4",
        "inline": {"open": True, "option": "Defer to Tuesday"},
    }
    assert older_rec["canPick"] is False
    assert older_rec["canRecheck"] is False

    newer_rec = saved["afterNewerReplyCurrentRecorded"]
    assert newer_rec["phase"] == "recorded"
    assert newer_rec["receipt"]["answer"]["option"] == "Keep current window"
    assert newer_rec["current"] == {
        "version": 5,
        "open": False,
        "ref": "ref-v5",
        "inline": {"open": False, "option": "Defer to Tuesday"},
    }

    cr = got["closedAndRefused"]
    assert cr["closedState"]["phase"] == "closed"
    assert cr["closedState"]["winner"] == "Answered in Slack"
    assert cr["closedState"]["receipt"] is None
    assert cr["closedState"]["canPick"] is False
    assert cr["closedStorageAfter"] is None
    assert cr["closedAfterOpenUpdate"]["phase"] == "closed"

    assert cr["refusedState"]["phase"] == "refused"
    assert cr["refusedState"]["refusal"]["winner"] == {
        "option": "Move to weekend",
        "source": "chat",
    }
    assert cr["refusedState"]["winner"] == {"option": "Move to weekend", "source": "chat"}
    assert cr["refusedState"]["receipt"] is None
    assert cr["refusedState"]["canPick"] is False
    assert cr["refusedState"]["canRecheck"] is False
    assert cr["refusedStorageAfter"] is None
    assert cr["refusedAfterOpenUpdate"]["phase"] == "refused"
    assert cr["blockedPickAfterRefused"]["blocked"] is True
    assert cr["refusedSends"] == 1

    hung = got["hungAndGuards"]
    assert hung["otherDecisionCanPick"] is True
    assert hung["otherDriveCanPick"] is True
    assert hung["duringHungSend"]["phase"] == "sending"
    assert hung["duringHungSend"]["canPick"] is False
    assert hung["duringHungSend"]["canRecheck"] is True
    assert hung["duringHungRead"]["phase"] == "checking"
    assert hung["duringHungRead"]["canPick"] is False
    assert hung["duringHungRead"]["canRecheck"] is True

    assert hung["wrongKeyReply"]["reason"] == "binding_mismatch"
    assert hung["wrongKeyReply"]["state"]["pending"]["binding"]["key"] == "key-hung-1"
    assert hung["wrongKeyReply"]["state"]["current"]["version"] == 1
    assert hung["wrongKeyReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["wrongDriveReply"]["reason"] == "binding_mismatch"
    assert hung["wrongDriveReply"]["state"]["current"]["version"] == 1
    assert hung["wrongDriveReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["wrongDecisionReply"]["reason"] == "binding_mismatch"
    assert hung["wrongDecisionReply"]["state"]["current"]["version"] == 1
    assert hung["wrongDecisionReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["afterPending"]["phase"] == "pending"
    assert hung["afterPending"]["as_of"] == {"epoch": 2, "position": 15}

    assert hung["stalePosReply"]["stale"] is True
    assert hung["stalePosReply"]["state"]["phase"] == "pending"
    assert hung["stalePosReply"]["state"]["pending"]["binding"]["key"] == "key-hung-1"

    assert hung["staleEpochReply"]["stale"] is True
    assert hung["staleEpochReply"]["state"]["phase"] == "pending"

    assert hung["afterRecovered"]["phase"] == "recorded"
    assert hung["afterRecovered"]["as_of"] == {"epoch": 3, "position": 1}
    assert hung["afterRecovered"]["receipt"]["answer"]["option"] == "Keep current window"

    assert hung["afterLateSettle"]["phase"] == "recorded"
    assert hung["afterLateSettle"]["receipt"]["answer"]["option"] == "Keep current window"
    assert hung["afterLateSettle"]["canPick"] is False
    assert hung["sendCount"] == 1
    assert hung["readCallIndex"] == 8
