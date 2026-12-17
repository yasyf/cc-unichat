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
                    return
                reply = {
                    "type": "key_status",
                    "binding": payload["binding"],
                    "as_of": {"epoch": 2, "position": 15},
                    "status": "recorded",
                    "receipt": {"answer": payload["answer"]},
                    "current": {"inline": {"version": 5, "open": False, "answer": payload["answer"]}},
                }
                writer.write(picture.response(200, json.dumps(reply).encode()))
            elif method == "POST" and path == "/fixture/status":
                payload = json.loads(body)
                st = plans[payload["binding"]["decision_id"]]
                st["statuses"].append(payload)
                step: StatusStep = st["status_plan"].pop(0)
                if step == "drop":
                    return
                assert callable(step)
                writer.write(picture.response(200, json.dumps(step(payload)).encode()))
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
      const loadUrl = (url) => new Promise((resolve) => {
        frame.addEventListener("load", () => resolve(), { once: true });
        frame.src = url;
      });
      const reloadFrame = () => new Promise((resolve) => {
        frame.addEventListener("load", () => resolve(), { once: true });
        frame.contentWindow.location.reload();
      });
      const metrics = async (decision) => (await fetch(`/fixture/metrics?decision=${decision}`)).json();
      const snap = () => {
        const win = frame.contentWindow;
        const doc = frame.contentDocument;
        const root = doc.getElementById("decision");
        const recheck = doc.querySelector('button[data-action="recheck"]');
        const picks = [...doc.querySelectorAll('button[data-pick-option]')].map((b) => ({
          option: b.dataset.pickOption,
          disabled: b.disabled,
          chosen: b.dataset.chosen === "true",
        }));
        const rawPending = win.localStorage.getItem(win.__fixture.storageKey);
        return {
          phase: root.dataset.phase,
          canPick: root.dataset.canPick === "true",
          canRecheck: root.dataset.canRecheck === "true",
          pendingKey: root.dataset.pendingKey || null,
          statusText: doc.querySelector('[data-role="status"]').textContent.trim(),
          picks,
          recheckHidden: recheck.hidden,
          recheckDisabled: recheck.disabled,
          storedPending: rawPending ? JSON.parse(rawPending) : null,
        };
      };
      const clickPick = async (option) => {
        frame.contentDocument.querySelector(`button[data-pick-option="${option}"]`).click();
        await frame.contentWindow.__fixture.waitAction();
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
        },
      });
    })()"""
    try:
        dom, _ = await picture.capture(
            f"{base}/probe.html", tmp_path / "answer-recovery-browser", size=(960, 720), wait=wait_js
        )
    finally:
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
