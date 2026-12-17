from __future__ import annotations

import asyncio
import html
import json
import re
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from cc_unichat import picture

REPO_ROOT = Path(__file__).parent.parent
FIXTURE = Path(__file__).parent / "fixtures" / "answer-recovery-fixture.mjs"


def test_rebuild_answer_recovery_key_status_fencing_and_hung_reconnect() -> None:
    proc = subprocess.run(["bun", str(FIXTURE)], text=True, capture_output=True, check=True)
    got = json.loads(proc.stdout)

    drop = got["dropBeforeSave"]
    assert drop["initialCanPick"] is True
    assert drop["persistedRecords"][0] == {
        "type": "client_pending",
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
    assert drop["sentWrites"][0] == {
        "type": "write",
        "binding": {
            "key": "key-before-1",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "answer": {"action": "pick", "option": "Keep current window"},
        "decision_version_seen": 3,
        "created_under": {"epoch": 2, "position": 10},
    }
    assert drop["persistedRecords"][1] == {
        "type": "client_pending",
        "binding": {
            "key": "key-before-2",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "answer": {"action": "pick", "option": "Move to weekend"},
        "decision_version_seen": 4,
        "created_under": {"epoch": 2, "position": 18},
        "send_started": True,
    }
    assert drop["sentWrites"][1] == {
        "type": "write",
        "binding": {
            "key": "key-before-2",
            "drive_id": "drive-harbor",
            "decision_id": "dec-rollout",
        },
        "answer": {"action": "pick", "option": "Move to weekend"},
        "decision_version_seen": 4,
        "created_under": {"epoch": 2, "position": 18},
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
            "type": "status",
            "binding": {
                "key": "key-before-1",
                "drive_id": "drive-harbor",
                "decision_id": "dec-rollout",
            },
            "created_under": {"epoch": 2, "position": 10},
        }
    assert queries[4] == {
        "type": "status",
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
    assert older_rec["current"] == {"inline": {"version": 4, "open": True}}
    assert older_rec["canPick"] is False
    assert older_rec["canRecheck"] is False

    newer_rec = saved["afterNewerReplyCurrentRecorded"]
    assert newer_rec["phase"] == "recorded"
    assert newer_rec["receipt"]["answer"]["option"] == "Keep current window"
    assert newer_rec["current"] == {
        "inline": {
            "version": 5,
            "open": False,
            "answer": {"action": "pick", "option": "Defer to Tuesday"},
        }
    }

    cr = got["closedAndRefused"]
    expected_winner = {"action": "pick", "option": "Move to weekend"}
    assert cr["closedState"]["phase"] == "closed"
    assert cr["closedState"]["winner"] == expected_winner
    assert cr["closedState"]["receipt"] is None
    assert cr["closedState"]["canPick"] is False
    assert cr["closedStorageAfter"] is None
    assert cr["closedAfterOpenUpdate"]["phase"] == "closed"

    assert cr["refusedState"]["phase"] == "refused"
    assert cr["refusedState"]["refusal"]["winner"] == {
        "answer": expected_winner,
        "source": "chat",
    }
    assert cr["refusedState"]["winner"] == expected_winner
    assert cr["refusedState"]["receipt"] is None
    assert cr["refusedState"]["canPick"] is False
    assert cr["refusedState"]["canRecheck"] is False
    assert cr["refusedStorageAfter"]["type"] == "client_pending"
    assert cr["refusedStorageAfter"]["binding"]["key"] == "key-refused-1"
    assert cr["refusedAfterOpenUpdate"]["phase"] == "refused"
    assert cr["blockedPickAfterRefused"]["blocked"] is True
    assert cr["refusedSends"] == 1

    assert cr["reloadedRefusedBeforeRestore"]["phase"] == "unknown"
    assert cr["reloadedRefusedBeforeRestore"]["receipt"] is None
    assert cr["reloadedRefusedBeforeRestore"]["canPick"] is False
    assert cr["reloadedReadQueries"] == [
        {
            "type": "status",
            "binding": {
                "key": "key-refused-1",
                "drive_id": "drive-harbor",
                "decision_id": "dec-backup",
            },
            "created_under": {"epoch": 1, "position": 10},
        }
    ]
    assert cr["reloadedRefusedState"]["phase"] == "refused"
    assert cr["reloadedRefusedState"]["receipt"] is None
    assert cr["reloadedRefusedState"]["winner"] == expected_winner
    assert cr["reloadedRefusedState"]["canPick"] is False
    assert cr["reloadedRefusedState"]["canRecheck"] is False
    assert cr["blockedPickAfterReload"]["blocked"] is True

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
    assert hung["wrongKeyReply"]["state"]["current"] == {"inline": {"version": 1, "open": True}}
    assert hung["wrongKeyReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["wrongDriveReply"]["reason"] == "binding_mismatch"
    assert hung["wrongDriveReply"]["state"]["current"] == {"inline": {"version": 1, "open": True}}
    assert hung["wrongDriveReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["wrongDecisionReply"]["reason"] == "binding_mismatch"
    assert hung["wrongDecisionReply"]["state"]["current"] == {"inline": {"version": 1, "open": True}}
    assert hung["wrongDecisionReply"]["state"]["as_of"] == {"epoch": 2, "position": 10}

    assert hung["afterPending"]["phase"] == "pending"
    assert hung["afterPending"]["as_of"] == {"epoch": 2, "position": 15}

    assert hung["legacyReply"]["reason"] == "invalid_reply_type"
    assert hung["legacyReply"]["state"]["phase"] == "pending"
    assert hung["legacyReply"]["state"]["current"] == {"inline": {"version": 1, "open": True}}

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
    assert hung["readCallIndex"] == 9

    rb = got["refAndBoot"]
    assert rb["bootNullBefore"]["phase"] == "unknown"
    assert rb["bootNullBefore"]["canPick"] is False
    assert rb["bootNullAfterClosed"]["phase"] == "closed"
    assert rb["bootNullAfterClosed"]["canPick"] is False
    assert rb["bootNullAfterClosed"]["winner"] == {"action": "pick", "option": "Move to weekend"}
    assert rb["bootRefBefore"]["phase"] == "unknown"
    assert rb["bootRefBefore"]["canPick"] is False

    assert rb["afterMismatchedRef"]["phase"] == "unknown"
    assert rb["afterMismatchedRef"]["canPick"] is False
    assert rb["afterMismatchedRef"]["pending"]["binding"]["key"] == "key-ref-1"

    assert rb["afterMatchedRef"]["phase"] == "idle"
    assert rb["afterMatchedRef"]["canPick"] is True
    assert rb["afterMatchedRef"]["pending"] is None
    assert rb["afterMatchedRef"]["current"] == {"inline": {"version": 4, "open": True}}
    assert rb["afterMatchedRef"]["fence"] == {"kind": "log-cutoff", "at": 14}
    assert rb["afterFreshPick"]["phase"] == "recorded"
    assert len(rb["sentWrites"]) == 2
    assert rb["sentWrites"][1]["decision_version_seen"] == 4
    assert [c["refCurrent"]["ref"] for c in rb["resolvedCalls"]] == ["ref-v4-stale", "ref-v4"]

    ho = got["epochHandoff"]
    assert ho["queries"][0]["created_under"] == {"epoch": 7, "position": 4000}
    assert "fence_if_absent" not in ho["queries"][0]
    assert ho["afterUnfenced"]["phase"] == "unknown"
    assert ho["afterUnfenced"]["canPick"] is False
    assert ho["queries"][1]["created_under"] == {"epoch": 7, "position": 4000}
    assert ho["queries"][1]["fence_if_absent"] is True
    assert ho["afterFenced"]["phase"] == "idle"
    assert ho["afterFenced"]["canPick"] is True
    assert ho["afterFenced"]["as_of"] == {"epoch": 8, "position": 4003}
    assert ho["afterFenced"]["current"] == {"inline": {"version": 1, "open": True}}
    assert ho["persisted"][1]["binding"]["key"] == "key-handoff-2"
    assert ho["persisted"][1]["created_under"] == {"epoch": 8, "position": 4003}
    assert ho["persisted"][1]["decision_version_seen"] == 1
    assert ho["writes"][1]["binding"]["key"] == "key-handoff-2"
    assert ho["writes"][1]["created_under"] == {"epoch": 8, "position": 4003}
    assert ho["writes"][1]["decision_version_seen"] == 1
    assert ho["afterFreshPick"]["phase"] == "recorded"


@pytest.mark.anyio
async def test_browser_decision_fixture_drop_before_commit_vs_save_before_reply_across_reload(
    tmp_path: Path,
) -> None:
    try:
        picture.chrome()
    except picture.PictureError as error:
        pytest.skip(str(error))

    StatusStep = str | Callable[[dict[str, Any]], dict[str, Any]]
    plans: dict[str, dict[str, Any]] = {
        "dec-rollout-drop": {
            "current": {"inline": {"version": 3, "open": True}},
            "as_of": {"epoch": 2, "position": 10},
            "write_plan": ["drop_before_commit", "record"],
            "status_plan": [
                "drop",
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 2, "position": 12},
                    "status": "pending",
                    "current": {"inline": {"version": 3, "open": True}},
                },
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 2, "position": 13},
                    "status": "absent",
                    "current": {"inline": {"version": 3, "open": True}},
                },
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 2, "position": 14},
                    "status": "absent",
                    "fence": {"kind": "log-cutoff", "at": 14},
                    "current": {"inline": {"version": 4, "open": True}},
                },
            ],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-rollout-save": {
            "current": {"inline": {"version": 2, "open": True}},
            "as_of": {"epoch": 1, "position": 20},
            "write_plan": ["save_before_reply"],
            "status_plan": [
                "drop",
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 1, "position": 24},
                    "status": "recorded",
                    "receipt": {"answer": {"action": "pick", "option": "Keep current window"}},
                    "current": {
                        "inline": {
                            "version": 3,
                            "open": False,
                            "answer": {"action": "pick", "option": "Keep current window"},
                        }
                    },
                },
            ],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-rollout-closed": {
            "current": {"inline": {"version": 1, "open": True}},
            "as_of": {"epoch": 1, "position": 5},
            "write_plan": ["drop_before_commit"],
            "status_plan": [
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 1, "position": 8},
                    "status": "absent",
                    "fence": {"kind": "log-cutoff", "at": 8},
                    "current": {
                        "inline": {
                            "version": 2,
                            "open": False,
                            "answer": {"action": "pick", "option": "Move to weekend"},
                        }
                    },
                },
            ],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-rollout-ref": {
            "current": {"inline": {"version": 3, "open": True}},
            "as_of": {"epoch": 2, "position": 10},
            "refs": {
                "ref-v4-stale": {"inline": {"version": 3, "open": True}},
                "ref-v4": {"inline": {"version": 4, "open": True}},
            },
            "write_plan": ["drop_before_commit", "record"],
            "status_plan": [
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 2, "position": 13},
                    "status": "absent",
                    "fence": {"kind": "log-cutoff", "at": 13},
                    "current": {"version": 4, "open": True, "ref": "ref-v4-stale"},
                },
                lambda q: {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 2, "position": 14},
                    "status": "absent",
                    "fence": {"kind": "log-cutoff", "at": 14},
                    "current": {"version": 4, "open": True, "ref": "ref-v4"},
                },
            ],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-rollout-unresolved": {
            "current": {"inline": {"version": 1, "open": True}},
            "as_of": {"epoch": 1, "position": 1},
            "current_plan": ["drop"],
            "write_plan": [],
            "status_plan": [],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-reload-read-drop": {
            "current": {"inline": {"version": 2, "open": True}},
            "as_of": {"epoch": 1, "position": 20},
            "current_plan": ["ok", "hold_drop"],
            "held_started": asyncio.Event(),
            "hold_release": asyncio.Event(),
            "currents": 0,
            "write_plan": ["record"],
            "status_plan": [],
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-01-02b": {
            "current": {"inline": {"version": 3, "open": True}},
            "as_of": {"epoch": 7, "position": 1000},
            "write_plan": ["drop_before_commit", ("record", {"epoch": 7, "position": 1007}, 4)],
            "status_handler": lambda q: (
                {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 7, "position": 1006},
                    "status": "absent",
                    "fence": {"kind": "log-cutoff", "at": 1006},
                    "current": {"inline": {"version": 3, "open": True}},
                }
                if q.get("fence_if_absent") is True
                else {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 7, "position": 1002},
                    "status": "absent",
                    "current": {"inline": {"version": 3, "open": True}},
                }
            ),
            "writes": [],
            "commits": [],
            "statuses": [],
        },
        "dec-04-handoff": {
            "current": {"inline": {"version": 3, "open": True}},
            "as_of": {"epoch": 7, "position": 4000},
            "write_plan": ["drop_before_commit", ("record", {"epoch": 8, "position": 4004}, 2)],
            "status_handler": lambda q: (
                {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 8, "position": 4003},
                    "status": "absent",
                    "fence": {"kind": "epoch-handoff", "at": 4003},
                    "current": {"inline": {"version": 1, "open": True}},
                }
                if q.get("fence_if_absent") is True
                else {
                    "type": "key_status",
                    "binding": q["binding"],
                    "as_of": {"epoch": 8, "position": 4003},
                    "status": "absent",
                    "current": {"inline": {"version": 1, "open": True}},
                }
            ),
            "writes": [],
            "commits": [],
            "statuses": [],
        },
    }

    probe_html = (
        '<!doctype html><html><body style="margin:0">'
        '<iframe id="fixture" style="width:960px;height:720px;border:0"></iframe>'
        "</body></html>"
    ).encode()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            if not line:
                return
            parts = line.decode().split(" ")
            if len(parts) < 2:
                return
            method, raw_target = parts[0], parts[1]
            length = 0
            while (header := await reader.readline()) not in (b"\r\n", b"\n", b""):
                name, _, value = header.decode().partition(":")
                if name.lower() == "content-length":
                    length = int(value.strip())
            body = await reader.readexactly(length) if length else b""
            parsed = urlsplit(raw_target)
            path = parsed.path

            if path == "/probe.html":
                writer.write(picture.response(200, probe_html, "text/html"))
            elif method == "GET" and path == "/fixture/current":
                qs = parse_qs(parsed.query)
                st = plans[qs["decision"][0]]
                if "ref" in qs:
                    resolved = st.get("refs", {}).get(qs["ref"][0])
                    if resolved is None:
                        writer.write(picture.response(404, b""))
                    else:
                        writer.write(picture.response(200, json.dumps({"current": resolved}).encode()))
                else:
                    st["currents"] = st.get("currents", 0) + 1
                    cplan = st.get("current_plan")
                    if cplan:
                        step_cur = cplan.pop(0)
                        if step_cur == "hold_drop":
                            st["held_started"].set()
                            await st["hold_release"].wait()
                            return
                        if step_cur == "drop":
                            return
                        payload_cur = {"current": st["current"], "as_of": st["as_of"]} if step_cur == "ok" else step_cur
                        writer.write(picture.response(200, json.dumps(payload_cur).encode()))
                    else:
                        writer.write(
                            picture.response(200, json.dumps({"current": st["current"], "as_of": st["as_of"]}).encode())
                        )
            elif path == "/fixture/held":
                await plans[parse_qs(parsed.query)["decision"][0]]["held_started"].wait()
                writer.write(picture.response(200, b"{}"))
            elif path == "/fixture/release":
                plans[parse_qs(parsed.query)["decision"][0]]["hold_release"].set()
                writer.write(picture.response(200, b"{}"))
            elif path == "/fixture/metrics":
                dec = parse_qs(parsed.query)["decision"][0]
                st = plans[dec]
                metrics = {"commits": len(st["commits"]), "writes": len(st["writes"]), "statuses": len(st["statuses"])}
                writer.write(picture.response(200, json.dumps(metrics).encode()))
            elif method == "POST" and path == "/fixture/write":
                payload = json.loads(body)
                st = plans[payload["binding"]["decision_id"]]
                st["writes"].append(payload)
                action = st["write_plan"].pop(0)
                if action == "drop_before_commit":
                    return
                st["commits"].append(payload)
                if action == "save_before_reply":
                    st["current"] = {"inline": {"version": 3, "open": False, "answer": payload["answer"]}}
                    st["as_of"] = {"epoch": 1, "position": 21}
                    return
                rec_as_of = action[1] if isinstance(action, tuple) else {"epoch": 2, "position": 15}
                rec_version = action[2] if isinstance(action, tuple) else 5
                reply = {
                    "type": "key_status",
                    "binding": payload["binding"],
                    "as_of": rec_as_of,
                    "status": "recorded",
                    "receipt": {"answer": payload["answer"]},
                    "current": {"inline": {"version": rec_version, "open": False, "answer": payload["answer"]}},
                }
                st["current"] = reply["current"]
                st["as_of"] = reply["as_of"]
                writer.write(picture.response(200, json.dumps(reply).encode()))
            elif method == "POST" and path == "/fixture/status":
                payload = json.loads(body)
                st = plans[payload["binding"]["decision_id"]]
                st["statuses"].append(payload)
                handler = st.get("status_handler")
                if handler is not None:
                    reply = handler(payload)
                else:
                    step: StatusStep = st["status_plan"].pop(0)
                    if step == "drop":
                        return
                    assert callable(step)
                    reply = step(payload)
                st["as_of"] = reply["as_of"]
                if reply.get("current", {}).get("inline") is not None:
                    st["current"] = reply["current"]
                writer.write(picture.response(200, json.dumps(reply).encode()))
            else:
                target = (REPO_ROOT / path.lstrip("/")).resolve()
                if target.is_relative_to(REPO_ROOT.resolve()) and target.is_file():
                    kind = picture.TYPES.get(target.suffix, "application/octet-stream")
                    writer.write(picture.response(200, target.read_bytes(), kind))
                else:
                    writer.write(picture.response(404, b""))
            await writer.drain()
        finally:
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    wait_js = """(async () => {
      const frame = document.getElementById("fixture");
      const loadUrl = async (url) => {
        await new Promise((resolve) => {
          frame.addEventListener("load", () => resolve(), { once: true });
          frame.src = url;
        });
        await frame.contentWindow.__fixture.waitBoot();
      };
      const reloadFrame = async () => {
        await new Promise((resolve) => {
          frame.addEventListener("load", () => resolve(), { once: true });
          frame.contentWindow.location.reload();
        });
        await frame.contentWindow.__fixture.waitBoot();
      };
      const metrics = async (decision) => (await fetch(`/fixture/metrics?decision=${decision}`)).json();
      const snap = () => {
        const win = frame.contentWindow;
        const doc = frame.contentDocument;
        const root = doc.getElementById("decision");
        const recheck = doc.querySelector('button[data-action="recheck"]');
        const retryRead = doc.querySelector('button[data-action="retry-read"]');
        const picks = [...doc.querySelectorAll('button[data-pick-option]')].map((b) => ({
          option: b.dataset.pickOption,
          disabled: b.disabled,
          chosen: b.dataset.chosen === "true",
        }));
        const rawPending = win.localStorage.getItem(win.__fixture.storageKey);
        const st = win.__fixture.state();
        return {
          phase: root.dataset.phase,
          canPick: root.dataset.canPick === "true",
          canRecheck: root.dataset.canRecheck === "true",
          canRetryRead: root.dataset.canRetryRead === "true",
          pendingKey: root.dataset.pendingKey || null,
          asOf: st.as_of,
          current: st.current,
          statusText: doc.querySelector('[data-role="status"]').textContent.trim(),
          picks,
          recheckHidden: recheck.hidden,
          recheckDisabled: recheck.disabled,
          retryReadHidden: retryRead.hidden,
          retryReadDisabled: retryRead.disabled,
          storedPending: rawPending ? JSON.parse(rawPending) : null,
        };
      };
      const clickPick = async (option) => {
        frame.contentDocument.querySelector(`button[data-pick-option="${option}"]`).click();
        await frame.contentWindow.__fixture.waitAction();
      };
      const capturePick = async (option) => {
        const win = frame.contentWindow;
        const key = win.__fixture.storageKey;
        const persisted = [];
        const orig = win.Storage.prototype.setItem;
        win.Storage.prototype.setItem = function (k, v) {
          if (this === win.localStorage && k === key) persisted.push(JSON.parse(v));
          return orig.call(this, k, v);
        };
        try {
          await clickPick(option);
        } finally {
          win.Storage.prototype.setItem = orig;
        }
        return persisted;
      };
      const clickRecheck = async () => {
        frame.contentDocument.querySelector('button[data-action="recheck"]').click();
        await frame.contentWindow.__fixture.waitAction();
      };
      const triggerOnline = async () => {
        const win = frame.contentWindow;
        win.dispatchEvent(new win.Event("online"));
        await win.__fixture.waitRestore();
      };

      const dropUrl = "/tests/fixtures/answer-recovery-browser.html"
        + "?transport=http&drive=drive-harbor&decision=dec-rollout-drop&version=3&epoch=2&pos=10";
      await loadUrl(dropUrl);
      const dropInitial = snap();
      await clickPick("Keep current window");
      const dropAfterDrop = snap();
      const dropMetricsAfterDrop = await metrics("dec-rollout-drop");

      await reloadFrame();
      const dropInitialOnReload = frame.contentWindow.__fixture.initialSnapshot;
      await frame.contentWindow.__fixture.waitRestore();
      const dropAfterOfflineReload = snap();
      frame.contentWindow.__fixture.updateCurrent({ inline: { version: 3, open: true } }, { epoch: 2, position: 11 });
      const dropAfterOpenView = snap();
      const dropMetricsAfterReload = await metrics("dec-rollout-drop");

      await triggerOnline();
      const dropAfterReconnect = snap();
      await clickRecheck();
      const dropAfterUnfencedAbsent = snap();
      await clickRecheck();
      const dropAfterFencedAbsent = snap();
      const dropMetricsBeforeFreshPick = await metrics("dec-rollout-drop");

      await clickPick("Move to weekend");
      const dropAfterFreshPick = snap();
      const dropMetricsAfterFreshPick = await metrics("dec-rollout-drop");

      await reloadFrame();
      const dropInitialAfterRecordedReload = frame.contentWindow.__fixture.initialSnapshot;
      const dropAfterRecordedReload = snap();
      const dropBlockedAfterRecordedReload = await frame.contentWindow.__fixture.ctrl.pick("Keep current window");
      const dropMetricsAfterRecordedReload = await metrics("dec-rollout-drop");

      const saveUrl = "/tests/fixtures/answer-recovery-browser.html"
        + "?transport=http&drive=drive-harbor&decision=dec-rollout-save&version=2&epoch=1&pos=20";
      await loadUrl(saveUrl);
      const saveInitial = snap();
      await clickPick("Keep current window");
      const saveAfterDrop = snap();
      const saveMetricsAfterDrop = await metrics("dec-rollout-save");

      await reloadFrame();
      const saveInitialOnReload = frame.contentWindow.__fixture.initialSnapshot;
      await frame.contentWindow.__fixture.waitRestore();
      const saveAfterOfflineReload = snap();
      frame.contentWindow.__fixture.updateCurrent({ inline: { version: 2, open: true } }, { epoch: 1, position: 21 });
      const saveAfterOpenView = snap();
      const saveMetricsAfterReload = await metrics("dec-rollout-save");

      await triggerOnline();
      const saveAfterReconnect = snap();
      const saveMetricsAfterReconnect = await metrics("dec-rollout-save");

      await reloadFrame();
      const saveInitialAfterRecordedReload = frame.contentWindow.__fixture.initialSnapshot;
      const saveAfterRecordedReload = snap();
      const saveBlockedAfterRecordedReload = await frame.contentWindow.__fixture.ctrl.pick("Move to weekend");
      const saveMetricsAfterRecordedReload = await metrics("dec-rollout-save");

      const closedUrl = "/tests/fixtures/answer-recovery-browser.html"
        + "?transport=http&drive=drive-harbor&decision=dec-rollout-closed";
      await loadUrl(closedUrl);
      await clickPick("Keep current window");
      await reloadFrame();
      await frame.contentWindow.__fixture.waitRestore();
      const closedAfterRestore = snap();
      await reloadFrame();
      const closedInitialAfterReload = frame.contentWindow.__fixture.initialSnapshot;
      const closedAfterReload = snap();
      const closedBlockedAfterReload = await frame.contentWindow.__fixture.ctrl.pick("Defer to Tuesday");
      const closedMetricsAfterReload = await metrics("dec-rollout-closed");

      const refUrl = "/tests/fixtures/answer-recovery-browser.html"
        + "?transport=http&drive=drive-harbor&decision=dec-rollout-ref";
      await loadUrl(refUrl);
      await clickPick("Keep current window");
      const refAfterDrop = snap();
      await reloadFrame();
      await frame.contentWindow.__fixture.waitRestore();
      const refAfterMismatchedRef = snap();
      await clickRecheck();
      const refAfterMatchedRef = snap();
      const refMetricsBeforeFreshPick = await metrics("dec-rollout-ref");
      await clickPick("Move to weekend");
      const refAfterFreshPick = snap();
      await reloadFrame();
      const refInitialAfterRecordedReload = frame.contentWindow.__fixture.initialSnapshot;
      const refAfterRecordedReload = snap();
      const refMetricsAfterRecordedReload = await metrics("dec-rollout-ref");

      const unresolvedUrl = "/tests/fixtures/answer-recovery-browser.html"
        + "?transport=http&drive=drive-harbor&decision=dec-rollout-unresolved";
      await loadUrl(unresolvedUrl);
      const unresolvedInitial = frame.contentWindow.__fixture.initialSnapshot;
      const unresolvedAfterBoot = snap();

      const runNoAutoFence = async (decision) => {
        await loadUrl(`/tests/fixtures/answer-recovery-browser.html?transport=http&drive=drive-harbor&decision=${decision}`);
        await clickPick("Keep current window");
        const afterDrop = snap();
        await reloadFrame();
        await frame.contentWindow.__fixture.waitRestore();
        const afterReloadUnfenced = snap();
        const blockedWithoutFence = await frame.contentWindow.__fixture.ctrl.pick("Move to weekend");
        const metricsAfterReload = await metrics(decision);
        await clickRecheck();
        const afterExplicitRecheck = snap();
        const metricsAfterRecheck = await metrics(decision);
        await reloadFrame();
        const afterPostFenceReload = snap();
        const metricsAfterPostFenceReload = await metrics(decision);
        const persistedFreshPick = await capturePick("Move to weekend");
        const afterFreshPick = snap();
        const metricsAfterFreshPick = await metrics(decision);
        return {
          afterDrop,
          afterReloadUnfenced,
          blockedWithoutFence,
          metricsAfterReload,
          afterExplicitRecheck,
          metricsAfterRecheck,
          afterPostFenceReload,
          metricsAfterPostFenceReload,
          persistedFreshPick,
          afterFreshPick,
          metricsAfterFreshPick,
        };
      };

      const script0102b = await runNoAutoFence("dec-01-02b");
      const script04 = await runNoAutoFence("dec-04-handoff");

      await loadUrl(
        "/tests/fixtures/answer-recovery-browser.html?transport=http&drive=drive-harbor&decision=dec-reload-read-drop"
      );
      await clickPick("Keep current window");
      const bAfterRecorded = snap();
      const bReloadDone = new Promise((resolve) => {
        frame.addEventListener("load", () => resolve(), { once: true });
        frame.contentWindow.location.reload();
      });
      await fetch("/fixture/held?decision=dec-reload-read-drop");
      const bDuringHeldRead = snap();
      await fetch("/fixture/release?decision=dec-reload-read-drop");
      await bReloadDone;
      await frame.contentWindow.__fixture.waitBoot();
      const bAfterDroppedRead = snap();
      const bMetricsAfterDrop = await metrics("dec-reload-read-drop");
      frame.contentDocument.querySelector('button[data-action="retry-read"]').click();
      const bDuringRetryRead = snap();
      await frame.contentWindow.__fixture.waitAction();
      const bAfterRetryRead = snap();
      const bBlockedAfterRetry = await frame.contentWindow.__fixture.ctrl.pick("Move to weekend");
      const bMetricsAfterRetry = await metrics("dec-reload-read-drop");

      document.documentElement.dataset.probe = JSON.stringify({
        drop: {
          initial: dropInitial,
          afterDrop: dropAfterDrop,
          metricsAfterDrop: dropMetricsAfterDrop,
          initialOnReload: dropInitialOnReload,
          afterOfflineReload: dropAfterOfflineReload,
          afterOpenView: dropAfterOpenView,
          metricsAfterReload: dropMetricsAfterReload,
          afterReconnect: dropAfterReconnect,
          afterUnfencedAbsent: dropAfterUnfencedAbsent,
          afterFencedAbsent: dropAfterFencedAbsent,
          metricsBeforeFreshPick: dropMetricsBeforeFreshPick,
          afterFreshPick: dropAfterFreshPick,
          metricsAfterFreshPick: dropMetricsAfterFreshPick,
          initialAfterRecordedReload: dropInitialAfterRecordedReload,
          afterRecordedReload: dropAfterRecordedReload,
          blockedAfterRecordedReload: dropBlockedAfterRecordedReload,
          metricsAfterRecordedReload: dropMetricsAfterRecordedReload,
        },
        save: {
          initial: saveInitial,
          afterDrop: saveAfterDrop,
          metricsAfterDrop: saveMetricsAfterDrop,
          initialOnReload: saveInitialOnReload,
          afterOfflineReload: saveAfterOfflineReload,
          afterOpenView: saveAfterOpenView,
          metricsAfterReload: saveMetricsAfterReload,
          afterReconnect: saveAfterReconnect,
          metricsAfterReconnect: saveMetricsAfterReconnect,
          initialAfterRecordedReload: saveInitialAfterRecordedReload,
          afterRecordedReload: saveAfterRecordedReload,
          blockedAfterRecordedReload: saveBlockedAfterRecordedReload,
          metricsAfterRecordedReload: saveMetricsAfterRecordedReload,
        },
        closed: {
          afterRestore: closedAfterRestore,
          initialAfterReload: closedInitialAfterReload,
          afterReload: closedAfterReload,
          blockedAfterReload: closedBlockedAfterReload,
          metricsAfterReload: closedMetricsAfterReload,
        },
        ref: {
          afterDrop: refAfterDrop,
          afterMismatchedRef: refAfterMismatchedRef,
          afterMatchedRef: refAfterMatchedRef,
          metricsBeforeFreshPick: refMetricsBeforeFreshPick,
          afterFreshPick: refAfterFreshPick,
          initialAfterRecordedReload: refInitialAfterRecordedReload,
          afterRecordedReload: refAfterRecordedReload,
          metricsAfterRecordedReload: refMetricsAfterRecordedReload,
        },
        unresolved: {
          initial: unresolvedInitial,
          afterBoot: unresolvedAfterBoot,
        },
        script0102b,
        script04,
        reloadReadDrop: {
          afterRecorded: bAfterRecorded,
          duringHeldRead: bDuringHeldRead,
          afterDroppedRead: bAfterDroppedRead,
          metricsAfterDrop: bMetricsAfterDrop,
          duringRetryRead: bDuringRetryRead,
          afterRetryRead: bAfterRetryRead,
          blockedAfterRetry: bBlockedAfterRetry,
          metricsAfterRetry: bMetricsAfterRetry,
        },
      });
    })()"""
    try:
        dom, _ = await picture.capture(
            f"{base}/probe.html", tmp_path / "answer-recovery-browser", size=(960, 720), wait=wait_js
        )
    finally:
        plans["dec-reload-read-drop"]["hold_release"].set()
        server.close()
        await server.wait_closed()

    match = re.search(r'data-probe="([^"]*)"', dom)
    assert match is not None
    got = json.loads(html.unescape(match[1]))

    drop = got["drop"]
    drop_key = drop["afterDrop"]["pendingKey"]
    assert drop_key
    assert drop["initial"]["phase"] == "idle"
    assert all(not b["disabled"] for b in drop["initial"]["picks"])
    assert drop["initial"]["recheckHidden"] is True

    assert drop["afterDrop"]["phase"] == "unknown"
    assert all(b["disabled"] for b in drop["afterDrop"]["picks"])
    assert drop["afterDrop"]["recheckHidden"] is False and drop["afterDrop"]["recheckDisabled"] is False
    assert drop["afterDrop"]["storedPending"]["binding"]["key"] == drop_key
    assert drop["metricsAfterDrop"] == {"commits": 0, "writes": 1, "statuses": 0}

    assert drop["initialOnReload"]["phase"] == "unknown"
    assert drop["initialOnReload"]["canPick"] is False
    assert drop["initialOnReload"]["canRecheck"] is True
    assert drop["initialOnReload"]["pendingKey"] == drop_key
    assert all(drop["initialOnReload"]["pickDisabled"])
    assert drop["initialOnReload"]["recheckHidden"] is False

    assert drop["afterOfflineReload"]["phase"] == "unknown"
    assert all(b["disabled"] for b in drop["afterOfflineReload"]["picks"])
    assert drop["afterOpenView"]["phase"] == "unknown"
    assert all(b["disabled"] for b in drop["afterOpenView"]["picks"])
    assert drop["metricsAfterReload"] == {"commits": 0, "writes": 1, "statuses": 1}

    assert drop["afterReconnect"]["phase"] == "pending"
    assert all(b["disabled"] for b in drop["afterReconnect"]["picks"])
    assert drop["afterReconnect"]["recheckHidden"] is False

    assert drop["afterUnfencedAbsent"]["phase"] == "unknown"
    assert all(b["disabled"] for b in drop["afterUnfencedAbsent"]["picks"])
    assert drop["afterUnfencedAbsent"]["recheckHidden"] is False
    assert drop["afterUnfencedAbsent"]["storedPending"]["binding"]["key"] == drop_key

    assert drop["afterFencedAbsent"]["phase"] == "idle"
    assert all(not b["disabled"] for b in drop["afterFencedAbsent"]["picks"])
    assert drop["afterFencedAbsent"]["recheckHidden"] is True
    assert drop["afterFencedAbsent"]["storedPending"] is None
    assert drop["metricsBeforeFreshPick"] == {"commits": 0, "writes": 1, "statuses": 4}

    assert drop["afterFreshPick"]["phase"] == "recorded"
    assert all(b["disabled"] for b in drop["afterFreshPick"]["picks"])
    assert [b["option"] for b in drop["afterFreshPick"]["picks"] if b["chosen"]] == ["Move to weekend"]
    assert drop["afterFreshPick"]["storedPending"] is None
    assert drop["metricsAfterFreshPick"] == {"commits": 1, "writes": 2, "statuses": 4}

    drop_srv = plans["dec-rollout-drop"]
    assert len(drop_srv["writes"]) == 2
    assert len(drop_srv["commits"]) == 1
    assert drop_srv["writes"][0]["binding"]["key"] == drop_key
    assert drop_srv["writes"][1]["binding"]["key"] != drop_key
    assert drop_srv["commits"][0]["binding"]["key"] == drop_srv["writes"][1]["binding"]["key"]
    assert drop_srv["commits"][0]["decision_version_seen"] == 4
    assert all(q["binding"]["key"] == drop_key for q in drop_srv["statuses"])

    save = got["save"]
    save_key = save["afterDrop"]["pendingKey"]
    assert save_key
    assert save["initial"]["phase"] == "idle"
    assert save["afterDrop"]["phase"] == "unknown"
    assert all(b["disabled"] for b in save["afterDrop"]["picks"])
    assert save["metricsAfterDrop"] == {"commits": 1, "writes": 1, "statuses": 0}

    assert save["initialOnReload"]["phase"] == "unknown"
    assert save["initialOnReload"]["canPick"] is False
    assert save["initialOnReload"]["canRecheck"] is True
    assert save["initialOnReload"]["pendingKey"] == save_key
    assert all(save["initialOnReload"]["pickDisabled"])

    assert save["afterOfflineReload"]["phase"] == "unknown"
    assert save["afterOpenView"]["phase"] == "unknown"
    assert all(b["disabled"] for b in save["afterOpenView"]["picks"])
    assert save["metricsAfterReload"] == {"commits": 1, "writes": 1, "statuses": 1}

    assert save["afterReconnect"]["phase"] == "recorded"
    assert all(b["disabled"] for b in save["afterReconnect"]["picks"])
    assert [b["option"] for b in save["afterReconnect"]["picks"] if b["chosen"]] == ["Keep current window"]
    assert save["afterReconnect"]["recheckHidden"] is True
    assert save["afterReconnect"]["storedPending"] is None
    assert save["metricsAfterReconnect"] == {"commits": 1, "writes": 1, "statuses": 2}

    save_srv = plans["dec-rollout-save"]
    assert len(save_srv["commits"]) == 1
    assert len(save_srv["writes"]) == 1
    assert save_srv["commits"][0]["binding"]["key"] == save_key
    assert all(q["binding"]["key"] == save_key for q in save_srv["statuses"])

    assert drop["initialAfterRecordedReload"]["canPick"] is False
    assert all(drop["initialAfterRecordedReload"]["pickDisabled"])
    assert drop["afterRecordedReload"]["phase"] == "closed"
    assert drop["afterRecordedReload"]["canPick"] is False
    assert all(b["disabled"] for b in drop["afterRecordedReload"]["picks"])
    assert [b["option"] for b in drop["afterRecordedReload"]["picks"] if b["chosen"]] == ["Move to weekend"]
    assert drop["blockedAfterRecordedReload"]["blocked"] is True
    assert drop["metricsAfterRecordedReload"] == {"commits": 1, "writes": 2, "statuses": 4}

    assert save["initialAfterRecordedReload"]["canPick"] is False
    assert all(save["initialAfterRecordedReload"]["pickDisabled"])
    assert save["afterRecordedReload"]["phase"] == "closed"
    assert save["afterRecordedReload"]["canPick"] is False
    assert all(b["disabled"] for b in save["afterRecordedReload"]["picks"])
    assert [b["option"] for b in save["afterRecordedReload"]["picks"] if b["chosen"]] == ["Keep current window"]
    assert save["blockedAfterRecordedReload"]["blocked"] is True
    assert save["metricsAfterRecordedReload"] == {"commits": 1, "writes": 1, "statuses": 2}

    closed = got["closed"]
    assert closed["afterRestore"]["phase"] == "closed"
    assert closed["afterRestore"]["storedPending"] is None
    assert closed["initialAfterReload"]["canPick"] is False
    assert all(closed["initialAfterReload"]["pickDisabled"])
    assert closed["afterReload"]["phase"] == "closed"
    assert closed["afterReload"]["canPick"] is False
    assert all(b["disabled"] for b in closed["afterReload"]["picks"])
    assert [b["option"] for b in closed["afterReload"]["picks"] if b["chosen"]] == ["Move to weekend"]
    assert closed["blockedAfterReload"]["blocked"] is True
    assert closed["metricsAfterReload"] == {"commits": 0, "writes": 1, "statuses": 1}

    ref = got["ref"]
    ref_key = ref["afterDrop"]["pendingKey"]
    assert ref_key
    assert ref["afterMismatchedRef"]["phase"] == "unknown"
    assert ref["afterMismatchedRef"]["canPick"] is False
    assert all(b["disabled"] for b in ref["afterMismatchedRef"]["picks"])
    assert ref["afterMismatchedRef"]["storedPending"]["binding"]["key"] == ref_key

    assert ref["afterMatchedRef"]["phase"] == "idle"
    assert ref["afterMatchedRef"]["canPick"] is True
    assert all(not b["disabled"] for b in ref["afterMatchedRef"]["picks"])
    assert ref["afterMatchedRef"]["recheckHidden"] is True
    assert ref["afterMatchedRef"]["storedPending"] is None
    assert ref["metricsBeforeFreshPick"] == {"commits": 0, "writes": 1, "statuses": 2}

    assert ref["afterFreshPick"]["phase"] == "recorded"
    assert [b["option"] for b in ref["afterFreshPick"]["picks"] if b["chosen"]] == ["Move to weekend"]
    assert ref["initialAfterRecordedReload"]["canPick"] is False
    assert all(ref["initialAfterRecordedReload"]["pickDisabled"])
    assert ref["afterRecordedReload"]["phase"] == "closed"
    assert ref["afterRecordedReload"]["canPick"] is False
    assert [b["option"] for b in ref["afterRecordedReload"]["picks"] if b["chosen"]] == ["Move to weekend"]
    assert ref["metricsAfterRecordedReload"] == {"commits": 1, "writes": 2, "statuses": 2}
    ref_srv = plans["dec-rollout-ref"]
    assert len(ref_srv["writes"]) == 2
    assert ref_srv["writes"][1]["binding"]["key"] != ref_key
    assert ref_srv["commits"][0]["decision_version_seen"] == 4

    unresolved = got["unresolved"]
    assert unresolved["initial"]["canPick"] is False
    assert all(unresolved["initial"]["pickDisabled"])
    assert unresolved["afterBoot"]["phase"] == "unknown"
    assert unresolved["afterBoot"]["canPick"] is False
    assert all(b["disabled"] for b in unresolved["afterBoot"]["picks"])

    for label, decision_id, old_cursor, new_cursor, new_ver in [
        ("script0102b", "dec-01-02b", {"epoch": 7, "position": 1000}, {"epoch": 7, "position": 1006}, 3),
        ("script04", "dec-04-handoff", {"epoch": 7, "position": 4000}, {"epoch": 8, "position": 4003}, 1),
    ]:
        sc = got[label]
        srv = plans[decision_id]
        old_key = sc["afterDrop"]["pendingKey"]
        assert old_key
        assert sc["afterReloadUnfenced"]["phase"] == "unknown"
        assert sc["afterReloadUnfenced"]["canPick"] is False
        assert all(b["disabled"] for b in sc["afterReloadUnfenced"]["picks"])
        assert sc["blockedWithoutFence"]["blocked"] is True
        assert sc["metricsAfterReload"] == {"commits": 0, "writes": 1, "statuses": 1}

        assert sc["afterExplicitRecheck"]["phase"] == "idle"
        assert sc["afterExplicitRecheck"]["canPick"] is True
        assert sc["afterExplicitRecheck"]["storedPending"] is None
        assert sc["afterExplicitRecheck"]["asOf"] == new_cursor
        assert sc["afterExplicitRecheck"]["current"] == {"inline": {"version": new_ver, "open": True}}
        assert sc["metricsAfterRecheck"] == {"commits": 0, "writes": 1, "statuses": 2}

        assert sc["afterPostFenceReload"]["phase"] == "idle"
        assert sc["afterPostFenceReload"]["canPick"] is True
        assert sc["afterPostFenceReload"]["asOf"] == new_cursor
        assert sc["afterPostFenceReload"]["current"] == {"inline": {"version": new_ver, "open": True}}
        assert sc["metricsAfterPostFenceReload"] == {"commits": 0, "writes": 1, "statuses": 2}

        assert len(sc["persistedFreshPick"]) == 1
        persisted = sc["persistedFreshPick"][0]
        new_key = persisted["binding"]["key"]
        assert new_key and new_key != old_key
        assert persisted["created_under"] == new_cursor
        assert persisted["decision_version_seen"] == new_ver
        assert persisted["send_started"] is True

        assert sc["afterFreshPick"]["phase"] == "recorded"
        assert sc["metricsAfterFreshPick"] == {"commits": 1, "writes": 2, "statuses": 2}

        assert len(srv["statuses"]) == 2
        assert srv["statuses"][0]["binding"]["key"] == old_key
        assert srv["statuses"][0]["created_under"] == old_cursor
        assert "fence_if_absent" not in srv["statuses"][0]
        assert srv["statuses"][1]["binding"]["key"] == old_key
        assert srv["statuses"][1]["created_under"] == old_cursor
        assert srv["statuses"][1]["fence_if_absent"] is True

        assert len(srv["writes"]) == 2
        assert srv["writes"][0]["binding"]["key"] == old_key
        assert srv["writes"][0]["created_under"] == old_cursor
        assert srv["writes"][1]["binding"]["key"] == new_key
        assert srv["writes"][1]["created_under"] == new_cursor
        assert srv["writes"][1]["decision_version_seen"] == new_ver

    rrd = got["reloadReadDrop"]
    assert rrd["afterRecorded"]["phase"] == "recorded"
    assert rrd["afterRecorded"]["pendingKey"] is None
    assert rrd["afterRecorded"]["storedPending"] is None

    held = rrd["duringHeldRead"]
    assert held["phase"] == "loading"
    assert held["statusText"] == "Loading decision…"
    assert held["canPick"] is False and all(b["disabled"] for b in held["picks"])
    assert held["recheckHidden"] is True and held["retryReadHidden"] is True
    assert held["pendingKey"] is None and held["storedPending"] is None

    dropped = rrd["afterDroppedRead"]
    assert dropped["phase"] == "unknown"
    assert dropped["statusText"] == "Could not load decision · Retry read."
    assert dropped["canPick"] is False and all(b["disabled"] for b in dropped["picks"])
    assert dropped["recheckHidden"] is True
    assert dropped["canRetryRead"] is True
    assert dropped["retryReadHidden"] is False and dropped["retryReadDisabled"] is False
    assert dropped["pendingKey"] is None and dropped["storedPending"] is None
    assert rrd["metricsAfterDrop"] == {"commits": 1, "writes": 1, "statuses": 0}

    retrying = rrd["duringRetryRead"]
    assert retrying["phase"] == "loading"
    assert retrying["statusText"] == "Loading decision…"
    assert retrying["canPick"] is False and all(b["disabled"] for b in retrying["picks"])
    assert retrying["recheckHidden"] is True and retrying["retryReadHidden"] is True

    resolved = rrd["afterRetryRead"]
    assert resolved["phase"] == "closed"
    assert resolved["canPick"] is False and all(b["disabled"] for b in resolved["picks"])
    assert [b["option"] for b in resolved["picks"] if b["chosen"]] == ["Keep current window"]
    assert resolved["recheckHidden"] is True and resolved["retryReadHidden"] is True
    assert resolved["canRetryRead"] is False
    assert resolved["pendingKey"] is None and resolved["storedPending"] is None
    assert rrd["blockedAfterRetry"]["blocked"] is True
    assert rrd["metricsAfterRetry"] == {"commits": 1, "writes": 1, "statuses": 0}

    rrd_srv = plans["dec-reload-read-drop"]
    assert len(rrd_srv["writes"]) == 1
    assert len(rrd_srv["commits"]) == 1
    assert len(rrd_srv["statuses"]) == 0
    assert rrd_srv["currents"] == 3
