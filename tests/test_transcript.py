from __future__ import annotations

import asyncio
import json
import os
import select
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from cc_unichat import daemon, log, pi, run, web
from cc_unichat.daemon import Drives, PhysicalSlots
from cc_unichat.model import Ask, Effect, Post, Run, State, Task
from tests.test_isolation import http_get


async def unix_rpc(sock: Path, payload: dict[str, Any]) -> dict[str, Any]:
    reader, writer = await asyncio.open_unix_connection(str(sock))
    try:
        writer.write(json.dumps(payload).encode() + b"\n")
        await writer.drain()
        return json.loads((await reader.readline()).decode())
    finally:
        writer.close()


def test_transcript_replay_partial_writes_redaction_and_drivers(tmp_path: Path) -> None:
    stream = tmp_path / "worker.jsonl"
    long_reply = "A" * 5000
    lines = [
        {"type": "ccu.start", "host": "local"},
        {"type": "system", "subtype": "init"},
        {"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "Check build"}]}},
        {
            "type": "assistant",
            "message": {
                "content": [
                    {"type": "thinking", "thinking": "PRIVATE_REASONING_NEVER_SHOWN"},
                    {"type": "redacted_thinking", "data": "OPAQUE_REASONING"},
                    {"type": "text", "text": long_reply},
                ]
            },
        },
        {"type": "assistant", "message": {"content": [{"type": "text", "text": "dup note"}]}},
        {"type": "assistant", "message": {"content": [{"type": "text", "text": "dup note"}]}},
        {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "echo ping"}}]}},
        {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "t2", "name": "Bash", "input": {"command": "echo ping"}}]}},
        {
            "type": "user",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "t2",
                        "content": (
                            "https://example.test/f?token=SECRET_Q&ref=main "
                            "Authorization: Bearer SECRET_HDR "
                            "X-CCU-Token: SECRET_CCUTOK "
                            "ghp_1234567890abcdef task-123456789012345"
                        ),
                    }
                ]
            },
        },
        {"type": "job.out", "text": "job line"},
        {"type": "result", "subtype": "success", "result": long_reply},
        {"type": "ccu.exit", "code": 0},
    ]
    complete_bytes = "".join(json.dumps(r) + "\n" for r in lines).encode()
    tail_line = (json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "second wave"}]}}) + "\n").encode()
    split_at = len(tail_line) // 2

    # Write complete prefix plus an incomplete trailing record.
    stream.write_bytes(complete_bytes + tail_line[:split_at])
    first = run.transcript(stream, after=0)
    assert first["next"] == len(complete_bytes)
    assert [e["role"] for e in first["entries"]] == ["user", "assistant", "assistant", "assistant", "tool", "tool", "tool", "tool"]
    assert first["entries"][0]["text"] == "Check build"
    assert first["entries"][1]["text"] == long_reply
    assert [first["entries"][2]["text"], first["entries"][3]["text"]] == ["dup note", "dup note"]
    assert [first["entries"][4]["text"], first["entries"][5]["text"]] == ["Bash: echo ping", "Bash: echo ping"]
    assert first["entries"][4]["cursor"] < first["entries"][5]["cursor"]
    redacted = first["entries"][6]["text"]
    assert "SECRET_Q" not in redacted and "SECRET_HDR" not in redacted and "SECRET_CCUTOK" not in redacted and "ghp_1234567890abcdef" not in redacted
    assert "token=…&ref=main" in redacted and "Authorization: Bearer …" in redacted and "X-CCU-Token: …" in redacted
    assert "task-123456789012345" in redacted
    assert first["entries"][7]["text"] == "job line"
    dumped = json.dumps(first)
    assert "PRIVATE_REASONING_NEVER_SHOWN" not in dumped and "OPAQUE_REASONING" not in dumped and "ccu.start" not in dumped

    # Polling again while partial write is unfinished keeps cursor stable.
    assert run.transcript(stream, after=first["next"]) == {"entries": [], "next": first["next"]}

    # Finish the partial line and confirm incremental read does not inspect bytes between header and after.
    with stream.open("ab") as f:
        f.write(tail_line[split_at:])
    second = run.transcript(stream, after=first["next"])
    assert second == {"entries": [{"cursor": len(complete_bytes) + len(tail_line), "role": "assistant", "text": "second wave"}], "next": len(complete_bytes) + len(tail_line)}
    assert run.transcript(stream, after=second["next"]) == {"entries": [], "next": second["next"]}

    # Overwrite middle history (between header line and first["next"]) with garbage to prove prior history is not read.
    hdr_end = complete_bytes.index(b"\n") + 1
    corrupt_copy = tmp_path / "worker_seek.jsonl"
    corrupt_copy.write_bytes(complete_bytes[:hdr_end] + b"X" * (first["next"] - hdr_end) + tail_line)
    assert run.transcript(corrupt_copy, after=first["next"]) == second

    # Resident Pi coordinator stream: spans only this run, skips prior/next turns, internal cc-channel envelope, and thinking.
    res = tmp_path / "resident.jsonl"
    turn0 = (
        json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "PRIOR_TURN_TEXT"}]}})
        + "\n"
        + json.dumps({"type": "agent_settled", "aborted": False})
        + "\n"
    ).encode()
    turn1 = (
        json.dumps({"type": "agent_start"}) + "\n"
        + json.dumps({"type": "message_end", "message": {"role": "custom", "customType": "cc-channel:ccu", "content": '{"projection":{"secret":"INTERNAL_ENVELOPE"}}'}}) + "\n"
        + json.dumps({"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": "Status please"}]}}) + "\n"
        + json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "thinking", "thinking": "PI_PRIVATE_THOUGHT"}, {"type": "text", "text": "Coordinator reply text"}, {"type": "toolCall", "id": "c1", "name": "bash", "arguments": {"command": "echo ok"}}]}}) + "\n"
        + json.dumps({"type": "message_end", "message": {"role": "toolResult", "toolCallId": "c1", "isError": False, "content": [{"type": "text", "text": "ok"}]}}) + "\n"
        + json.dumps({"type": "agent_settled", "aborted": False}) + "\n"
    ).encode()
    turn2 = (
        json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "NEXT_TURN_TEXT"}]}})
        + "\n"
    ).encode()
    res.write_bytes(turn0 + turn1 + turn2)
    coord_stream = tmp_path / "coord.jsonl"
    coord_stream.write_text(json.dumps({"type": "ccu.start", "driver": pi.DRIVER, "resident": str(res), "offset": len(turn0)}) + "\n")
    pi_first = run.transcript(coord_stream, after=0)
    assert pi_first["next"] == len(turn1)
    assert [(e["role"], e["text"]) for e in pi_first["entries"]] == [
        ("user", "Status please"),
        ("assistant", "Coordinator reply text"),
        ("tool", "Bash: echo ok"),
        ("tool", "ok"),
    ]
    pi_dump = json.dumps(pi_first)
    assert "PRIOR_TURN_TEXT" not in pi_dump and "NEXT_TURN_TEXT" not in pi_dump and "INTERNAL_ENVELOPE" not in pi_dump and "PI_PRIVATE_THOUGHT" not in pi_dump
    # Subsequent poll at span end must not read into turn2.
    assert run.transcript(coord_stream, after=pi_first["next"]) == {"entries": [], "next": pi_first["next"]}

    # Codex stream: translates agent_message and command_execution, drops reasoning and turn.completed duplicate.
    cx = tmp_path / "codex.jsonl"
    cx.write_text(
        "\n".join(
            json.dumps(r)
            for r in (
                {"type": "ccu.start", "host": "local", "model": "gpt-5"},
                {"type": "thread.started", "thread_id": "th-1"},
                {"type": "item.started", "item": {"id": "i1", "type": "command_execution", "command": "ls"}},
                {"type": "item.completed", "item": {"id": "i1", "type": "command_execution", "aggregated_output": "a.py", "exit_code": 0}},
                {"type": "item.completed", "item": {"id": "i2", "type": "reasoning", "text": "CODEX_PRIVATE_REASONING"}},
                {"type": "item.completed", "item": {"id": "i3", "type": "agent_message", "text": "Codex done"}},
                {"type": "turn.completed", "usage": {"input_tokens": 10, "output_tokens": 5}},
            )
        )
        + "\n"
    )
    cx_out = run.transcript(cx, after=0)
    assert [(e["role"], e["text"]) for e in cx_out["entries"]] == [("tool", "Bash: ls"), ("tool", "a.py"), ("assistant", "Codex done")]
    assert "CODEX_PRIVATE_REASONING" not in json.dumps(cx_out)


@pytest.mark.anyio
async def test_transcript_http_and_unix_socket_auth_and_drive_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        p = tmp_path / f"{rid}.jsonl"
        p.write_text(
            json.dumps({"type": "ccu.start", "host": "local"}) + "\n"
            + json.dumps({"type": "assistant", "message": {"content": [{"type": "thinking", "thinking": f"HIDDEN_{rid}"}, {"type": "text", "text": f"reply from {rid} sk-1234567890abcdef"}]}}) + "\n"
        )
        return "run.started", rid, {"host": "local", "stream": str(p), "pid": 1}

    executors = {k: noop for k in ("run.follow", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
    store = log.DriveLog(tmp_path / "drives.db")
    drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
    channel = web.Web(drives, owner="owner@example.test")
    peer_login = ["tagged-devices"]

    async def fake_whois(*_args: str) -> str:
        return json.dumps({"Node": {"Name": "peer-1.example.invalid."}, "UserProfile": {"LoginName": peer_login[0]}})

    monkeypatch.setattr(web, "run", fake_whois)
    local_srv = await asyncio.start_server(lambda r, w: channel.handle(r, w, True), "127.0.0.1", 0)
    tailnet_srv = await asyncio.start_server(lambda r, w: channel.handle(r, w, False), "127.0.0.1", 0)
    sock = tmp_path / "ccu.sock"
    unix_srv = await drives.listen(sock)
    lport, tport = local_srv.sockets[0].getsockname()[1], tailnet_srv.sockets[0].getsockname()[1]
    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        da.submit("owner.said", "C1/1.0", {"text": "hello coord", "channel": "C1"})
        da.submit("judge.answered", f"ask-{da.state.seq}", {"question": "route", "lane": "lane-a", "channel": "C1"})
        da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
        da_task = next(t.id for t in da.state.live(Task) if t.ask == da_ask)
        run_a = next(r.id for r in da.state.live(Run) if r.about == da_task)
        coord_a = da.state["lane-a"].run
        assert coord_a is not None

        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
        db_ask = next(a.id for a in db.state.live(Ask) if a.mail)
        db_task = next(t.id for t in db.state.live(Task) if t.ask == db_ask)
        run_b = next(r.id for r in db.state.live(Run) if r.about == db_task)
        while pending := [t for t in (*da.running, *db.running) if not t.done()]:
            await asyncio.gather(*pending)
        da.submit("run.alive", run_a, {"progress": "building alpha"})

        tok = {"X-CCU-Token": channel.token}
        # Authorization checks: unauthenticated, bad token, and non-owner tailnet peer are all 403.
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?drive=drive-a&after=0"))[0] == 403
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?drive=drive-a&after=0", {"X-CCU-Token": "wrong"}))[0] == 403
        assert (await http_get(tport, f"/api/run/{run_a}/transcript?drive=drive-a&after=0", tok))[0] == 403
        peer_login[0] = "owner@example.test"
        code_tn, body_tn = await http_get(tport, f"/api/run/{coord_a}/transcript?drive=drive-a&after=0", tok)
        assert code_tn == 200 and json.loads(body_tn)["entries"][0]["text"] == f"reply from {coord_a} …"

        # Validation and drive isolation.
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?after=0", tok))[0] == 400
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?drive=missing&after=0", tok))[0] == 404
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?drive=drive-a&after=-1", tok))[0] == 400
        assert (await http_get(lport, f"/api/run/{run_a}/transcript?drive=drive-a&after=abc", tok))[0] == 400
        assert (await http_get(lport, f"/api/run/{run_b}/transcript?drive=drive-a&after=0", tok))[0] == 404

        code_ok, body_ok = await http_get(lport, f"/api/run/{run_a}/transcript?drive=drive-a&after=0", tok)
        assert code_ok == 200
        http_payload = json.loads(body_ok)
        assert http_payload["entries"][0]["role"] == "assistant"
        assert http_payload["entries"][0]["text"] == f"reply from {run_a} …"
        assert f"HIDDEN_{run_a}" not in body_ok.decode()

        # Remote /ccu worker path refuses both transcript and workers.
        assert "refused" in await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0}, local=False)
        assert "refused" in await drives.respond({"drive": "drive-a", "kind": "workers", "subject": ""}, local=False)

        # Normal local Unix socket serves scoped transcript and open workers list with strict drive isolation.
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0}) == http_payload
        tx_b = await unix_rpc(sock, {"drive": "drive-b", "kind": "transcript", "subject": run_b, "after": 0})
        assert tx_b["entries"][0]["text"] == f"reply from {run_b} …"
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_b, "after": 0}) == {"unknown": run_b}
        assert await unix_rpc(sock, {"drive": "drive-b", "kind": "transcript", "subject": run_a, "after": 0}) == {"unknown": run_a}
        assert "refused" in await unix_rpc(sock, {"kind": "transcript", "subject": run_a, "after": 0})
        assert "refused" in await unix_rpc(sock, {"drive": "missing", "kind": "transcript", "subject": run_a, "after": 0})
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": -1})

        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": ""}) == {
            "workers": [
                {"run": run_a, "role": "builder", "lane": "lane-a", "about": da_task, "progress": "building alpha"},
                {"run": coord_a, "role": "owner", "lane": "lane-a", "about": "lane-a", "progress": None},
            ],
            "coordinator": {"lane": "lane-a", "runs": [coord_a]},
        }
        assert await unix_rpc(sock, {"drive": "drive-b", "kind": "workers", "subject": ""}) == {
            "workers": [{"run": run_b, "role": "builder", "lane": "lane-b", "about": db_task, "progress": None}],
            "coordinator": {"lane": "lane-b", "runs": []},
        }
        assert "refused" in await unix_rpc(sock, {"kind": "workers", "subject": ""})
        assert "refused" in await unix_rpc(sock, {"drive": "missing", "kind": "workers", "subject": ""})
        db.submit("run.ended", run_b, {"outcome": "ok"})
        wb_after = await unix_rpc(sock, {"drive": "drive-b", "kind": "workers", "subject": ""})
        assert run_b not in {w["run"] for w in wb_after["workers"]}
    finally:
        unix_srv.close()
        local_srv.close()
        tailnet_srv.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_terminal_steer_and_coordinator_turns_across_drives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        p = tmp_path / f"{rid}.jsonl"
        p.write_text(
            json.dumps({"type": "ccu.start", "host": "local"}) + "\n"
            + json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": f"turn {rid} sk-secret1234567890"}]}}) + "\n"
        )
        return "run.started", rid, {"host": "local", "stream": str(p), "pid": 1}

    executors = {k: noop for k in ("run.follow", "run.stop", "run.steer", "lane.stop", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
    db_path, sock = tmp_path / "steer.db", tmp_path / "steer.sock"
    store = log.DriveLog(db_path)
    drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
    unix_srv = await drives.listen(sock)

    async def settle_all() -> None:
        while pending := [t for d in drives.daemons.values() for t in d.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("lane.configured", "lane-extra", {"channel": "C1X"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
        await settle_all()
        asks_a, asks_b = {a.id for a in da.state.of(Ask)}, {a.id for a in db.state.of(Ask)}
        mail_b = next(a.mail for a in db.state.of(Ask) if a.mail)

        # Remote, worker-run, wrong-lane, wrong-mailbox, and malformed steers are refused.
        assert "refused" in await drives.respond({"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "x", "request_id": "r0"}}, local=False)
        for bad in (
            {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "x", "request_id": "r0", "run": "run-1"}},
            {"drive": "drive-a", "kind": "steer", "subject": "lane-b", "data": {"text": "x", "request_id": "r0"}},
            {"drive": "drive-a", "kind": "steer", "subject": "lane-extra", "data": {"text": "x", "request_id": "r0"}},
            {"drive": "drive-a", "kind": "steer", "subject": f"lane-a@{mail_b}", "data": {"text": "x", "request_id": "r0"}},
            {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "  ", "request_id": "r0"}},
            {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "x"}},
            {"drive": "missing", "kind": "steer", "subject": "lane-a", "data": {"text": "x", "request_id": "r0"}},
            {"drive": "drive-a", "kind": "workers", "subject": "", "after_run": 123},
        ):
            assert "refused" in await unix_rpc(sock, bad)
        assert da.state["lane-a"].run is None and db.state["lane-b"].run is None

        # Steer wakes owning coordinator with a note, never an ask or owner post; retries are idempotent per drive.
        q1 = await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn one", "request_id": "req-1"}})
        assert q1["status"] == "queued" and isinstance(q1["seq"], int)
        await settle_all()
        t1 = da.state["lane-a"].run
        assert t1 is not None and {a.id for a in da.state.of(Ask)} == asks_a and not list(da.state.of(Post))
        assert db.state["lane-b"].run is None

        seq_after_q1 = da.state.seq
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn one", "request_id": "req-1"}}) == q1
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "changed", "request_id": "req-1"}})
        assert da.state.seq == seq_after_q1 and da.state[t1].inbox == ()

        # Same request_id on drive-b is isolated and steers drive-b's own coordinator only.
        qb1 = await unix_rpc(sock, {"drive": "drive-b", "kind": "steer", "subject": "lane-b", "data": {"text": "beta one", "request_id": "req-1"}})
        assert qb1["status"] == "queued" and qb1["seq"] != q1["seq"]
        await settle_all()
        bt1 = db.state["lane-b"].run
        assert bt1 is not None and {a.id for a in db.state.of(Ask)} == asks_b and not list(db.state.of(Post))

        # Live steer queues for next turn when unread; successive turns appear in turn order with after_run & bounds.
        q2 = await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn two", "request_id": "req-2"}})
        assert q2 == {"status": "queued", "seq": q2["seq"]} and q2["seq"] in da.state[t1].inbox
        da.submit("run.ended", t1, {"outcome": "ok"})
        await settle_all()
        t2 = da.state["lane-a"].run
        assert t2 is not None and t2 != t1

        da.submit("run.ended", t2, {"outcome": "ok"})
        q3 = await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn three", "request_id": "req-3"}})
        assert q3["status"] == "queued"
        await settle_all()
        t3 = da.state["lane-a"].run
        assert t3 is not None and t3 != t2
        assert {a.id for a in da.state.of(Ask)} == asks_a and not list(da.state.of(Post))

        wa_all = await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": ""})
        assert wa_all["coordinator"] == {"lane": "lane-a", "runs": [t1, t2, t3]}
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": "", "after_run": t1}))["coordinator"] == {"lane": "lane-a", "runs": [t2, t3]}
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": "", "data": {"after_run": t2}}))["coordinator"] == {"lane": "lane-a", "runs": [t3]}
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": "", "after_run": t3}))["coordinator"] == {"lane": "lane-a", "runs": []}
        assert (await unix_rpc(sock, {"drive": "drive-b", "kind": "workers", "subject": ""}))["coordinator"] == {"lane": "lane-b", "runs": [bt1]}

        # Reuse transcript across closed and live coordinator turns.
        for rid in (t1, t2, t3):
            tx = await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": rid, "after": 0})
            assert tx["entries"][0]["text"] == f"turn {rid} …"

        # Bounded window: tail when after_run omitted, forward page when after_run supplied.
        da.submit("run.ended", t3, {"outcome": "ok"})
        await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn four", "request_id": "req-4"}})
        await settle_all()
        t4 = da.state["lane-a"].run
        assert t4 is not None and t4 != t3
        monkeypatch.setattr(daemon, "COORD_RUNS", 2)
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": ""}))["coordinator"]["runs"] == [t3, t4]
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": "", "after_run": t1}))["coordinator"]["runs"] == [t2, t3]
        assert (await unix_rpc(sock, {"drive": "drive-a", "kind": "workers", "subject": "", "after_run": t3}))["coordinator"]["runs"] == [t4]

        # Stopped lane refuses new steers.
        db.submit("lane.stopped", "lane-b", {"why": "done"})
        assert "refused" in await unix_rpc(sock, {"drive": "drive-b", "kind": "steer", "subject": "lane-b", "data": {"text": "late", "request_id": "req-late"}})
    finally:
        unix_srv.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()

    # Durable retry and coordinator turn list survive restart.
    store2 = log.DriveLog(db_path)
    drives2 = Drives(store2, executors, now=lambda: 200.0, slots=PhysicalSlots(local=4, boxes=2))
    try:
        assert drives2.answer({"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "turn one", "request_id": "req-1"}}) == q1
        assert drives2.answer({"drive": "drive-a", "kind": "workers", "subject": "", "after_run": t2})["coordinator"] == {"lane": "lane-a", "runs": [t3, t4]}
    finally:
        for d in drives2.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store2.db.close()


@pytest.mark.anyio
async def test_held_transcript_wait_follow_turn_partial_and_disconnect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    watch_opens, active_watches, wake_count = [0], [0], [0]
    real_watched = run.watched if hasattr(select, "kqueue") else None

    @contextmanager
    def tracked_watched(spool: Any) -> Iterator[Any]:
        watch_opens[0] += 1
        active_watches[0] += 1
        try:
            if real_watched is not None:
                with real_watched(spool) as raw_wake:
                    async def wake() -> None:
                        await raw_wake()
                        wake_count[0] += 1

                    yield wake
            else:
                fd = spool if isinstance(spool, int) else spool.fileno()
                seen = [os.fstat(fd).st_size]

                async def wake() -> None:
                    while (cur := os.fstat(fd).st_size) == seen[0]:
                        await asyncio.sleep(0.01)
                    seen[0] = cur
                    wake_count[0] += 1

                yield wake
        finally:
            active_watches[0] -= 1

    monkeypatch.setattr(run, "watched", tracked_watched)

    async def wait_until(cond: Callable[[], bool], timeout: float = 2.0) -> None:
        end = asyncio.get_running_loop().time() + timeout
        while not cond():
            assert asyncio.get_running_loop().time() < end, "timed out waiting for condition"
            await asyncio.sleep(0.01)

    res_a = tmp_path / "resident-a.jsonl"
    res_a.write_bytes(b"")

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        p = tmp_path / f"{rid}.jsonl"
        if effect.data.get("role") == "owner" and effect.data.get("about") == "lane-a":
            p.write_text(json.dumps({"type": "ccu.start", "driver": pi.DRIVER, "resident": str(res_a), "offset": res_a.stat().st_size}) + "\n")
        else:
            p.write_text(
                json.dumps({"type": "ccu.start", "host": "local"}) + "\n"
                + json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": f"init {rid}"}]}}) + "\n"
            )
        return "run.started", rid, {"host": "local", "stream": str(p), "pid": 1}

    executors = {k: noop for k in ("run.follow", "run.stop", "run.steer", "lane.stop", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
    store = log.DriveLog(tmp_path / "held.db")
    drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
    channel = web.Web(drives)
    sock = tmp_path / "held.sock"
    unix_srv = await drives.listen(sock)
    await channel.listen(port=0)

    async def settle_all() -> None:
        while pending := [t for d in drives.daemons.values() for t in d.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        da, db = drives.open("drive-a"), drives.open("drive-b")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        db.submit("lane.configured", "lane-b", {"channel": "C2"})
        db.submit("drive.started", "lane-b", {"drive": {"deliverable": "Beta", "items": [{"id": "w1", "worker": "builder", "brief": "b1"}]}})
        await settle_all()
        run_a = next(r.id for r in da.state.live(Run) if r.role == "builder")
        run_b = next(r.id for r in db.state.live(Run) if r.role == "builder")

        # Scoped auth, validation, drive isolation, and non-waiting format preservation.
        assert "refused" in await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0, "wait": True}, local=False)
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0, "wait": "yes"})
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0, "wait": True, "follow_turn": 1})
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_b, "after": 0, "wait": True}) == {"unknown": run_b}
        plain = await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0})
        assert set(plain) == {"entries", "next"} and plain["entries"][0]["text"] == f"init {run_a}"
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0, "wait": False}) == plain
        imm = await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0, "wait": True})
        assert imm == plain | {"ended": False}

        # Worker wait:true holds at EOF through partial writes without spinning, then returns on complete entry.
        stream_a = Path(da.state[run_a].stream or "")
        line2 = (json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "after partial"}]}}) + "\n").encode()
        c1, c2 = len(line2) // 3, (2 * len(line2)) // 3
        with stream_a.open("ab") as f:
            f.write(line2[:c1])
        w_task = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": imm["next"], "wait": True}))
        await wait_until(lambda: active_watches[0] == 1 and len(channel._tx_waiters.get("drive-a", ())) == 1)
        wakes_0, opens_0 = wake_count[0], watch_opens[0]
        await asyncio.sleep(0.05)
        assert not w_task.done() and wake_count[0] == wakes_0 and watch_opens[0] == opens_0
        with stream_a.open("ab") as f:
            f.write(line2[c1:c2])
        await wait_until(lambda: wake_count[0] >= wakes_0 + 1)
        await asyncio.sleep(0.05)
        assert not w_task.done() and watch_opens[0] == opens_0
        with stream_a.open("ab") as f:
            f.write(line2[c2:])
        got = await asyncio.wait_for(w_task, 2.0)
        assert got == {"entries": [{"cursor": imm["next"] + len(line2), "role": "assistant", "text": "after partial"}], "next": imm["next"] + len(line2), "ended": False}
        assert active_watches[0] == 0 and not channel._tx_waiters and not da.followers

        # Worker wait:true returns immediately on run state change; ended worker does not hang on follow_turn.
        end_task = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": got["next"], "wait": True}))
        await wait_until(lambda: active_watches[0] == 1 and len(channel._tx_waiters.get("drive-a", ())) == 1)
        da.submit("run.ended", run_a, {"outcome": "ok"})
        assert await asyncio.wait_for(end_task, 2.0) == {"entries": [], "next": got["next"], "ended": True}
        assert active_watches[0] == 0 and not channel._tx_waiters
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": got["next"], "wait": True, "follow_turn": True}) == {"entries": [], "next": got["next"], "ended": True}

        # Client disconnect releases both runner.watched and waiters promptly.
        b0 = await unix_rpc(sock, {"drive": "drive-b", "kind": "transcript", "subject": run_b, "after": 0})
        _, w_disc = await asyncio.open_unix_connection(str(sock))
        w_disc.write(json.dumps({"drive": "drive-b", "kind": "transcript", "subject": run_b, "after": b0["next"], "wait": True}).encode() + b"\n")
        await w_disc.drain()
        await wait_until(lambda: active_watches[0] == 1 and len(channel._tx_waiters.get("drive-b", ())) == 1)
        w_disc.close()
        await w_disc.wait_closed()
        await wait_until(lambda: active_watches[0] == 0 and not channel._tx_waiters)

        # Resident Pi coordinator wait:true, follow_turn across turns, drive isolation, and already-started next_run.
        await settle_all()
        t1 = da.state["lane-a"].run
        assert t1 is not None
        t1_wait = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": 0, "wait": True, "follow_turn": True}))
        await wait_until(lambda: active_watches[0] == 1 and len(channel._tx_waiters.get("drive-a", ())) == 1)
        with res_a.open("ab") as f:
            f.write(
                (
                    json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "coord turn 1"}]}}) + "\n"
                    + json.dumps({"type": "agent_settled", "aborted": False}) + "\n"
                ).encode()
            )
        t1_got = await asyncio.wait_for(t1_wait, 2.0)
        assert [(e["role"], e["text"]) for e in t1_got["entries"]] == [("assistant", "coord turn 1")] and t1_got["ended"] is False
        da.submit("run.ended", t1, {"outcome": "ok"})
        assert da.state["lane-a"].run is None
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": t1_got["next"], "wait": True}) == {"entries": [], "next": t1_got["next"], "ended": True}

        ft_task = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": t1_got["next"], "wait": True, "follow_turn": True}))
        await wait_until(lambda: len(channel._tx_waiters.get("drive-a", ())) == 1)
        assert active_watches[0] == 0
        assert await unix_rpc(sock, {"drive": "drive-b", "kind": "transcript", "subject": "", "after": 0, "wait": True}) == {"unknown": ""}
        pre_b = asyncio.create_task(
            unix_rpc(sock, {"drive": "drive-b", "kind": "transcript", "subject": "", "after": 0, "wait": True, "follow_turn": True})
        )
        await wait_until(lambda: len(channel._tx_waiters.get("drive-b", ())) == 1)
        await unix_rpc(sock, {"drive": "drive-b", "kind": "steer", "subject": "lane-b", "data": {"text": "other drive", "request_id": "ht-b1"}})
        await settle_all()
        tb1 = db.state["lane-b"].run
        assert tb1 is not None and await asyncio.wait_for(pre_b, 2.0) == {"entries": [], "next": 0, "ended": True, "next_run": tb1}
        await asyncio.sleep(0.05)
        assert not ft_task.done()
        await unix_rpc(sock, {"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "t2", "request_id": "ht-2"}})
        ft_res = await asyncio.wait_for(ft_task, 2.0)
        t2 = da.state["lane-a"].run
        assert t2 is not None and t2 != t1
        assert ft_res == {"entries": [], "next": t1_got["next"], "ended": True, "next_run": t2} and not channel._tx_waiters

        # Client resets cursor to 0 for next_run; already-started next_run also returns immediately from t1 EOF.
        t2_wait = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t2, "after": 0, "wait": True, "follow_turn": True}))
        await settle_all()
        with res_a.open("ab") as f:
            f.write(
                (
                    json.dumps({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": "coord turn 2"}]}}) + "\n"
                    + json.dumps({"type": "agent_settled", "aborted": False}) + "\n"
                ).encode()
            )
        t2_got = await asyncio.wait_for(t2_wait, 2.0)
        assert [(e["role"], e["text"]) for e in t2_got["entries"]] == [("assistant", "coord turn 2")] and t2_got["ended"] is False
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": t1_got["next"], "wait": True, "follow_turn": True}) == {"entries": [], "next": t1_got["next"], "ended": True, "next_run": t2}

        # Disconnect while waiting for next coordinator turn releases waiters; stopped lane returns immediately.
        da.submit("run.ended", t2, {"outcome": "ok"})
        _, w_ft = await asyncio.open_unix_connection(str(sock))
        w_ft.write(json.dumps({"drive": "drive-a", "kind": "transcript", "subject": t2, "after": t2_got["next"], "wait": True, "follow_turn": True}).encode() + b"\n")
        await w_ft.drain()
        await wait_until(lambda: len(channel._tx_waiters.get("drive-a", ())) == 1)
        w_ft.close()
        await w_ft.wait_closed()
        await wait_until(lambda: not channel._tx_waiters)
        with monkeypatch.context() as mp:
            mp.setattr(web, "HOLD_WAIT", 0.08)
            assert await asyncio.wait_for(
                unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t2, "after": t2_got["next"], "wait": True, "follow_turn": True}),
                2.0,
            ) == {"entries": [], "next": t2_got["next"], "ended": True, "waiting": True}
        da.submit("lane.stopped", "lane-a", {"why": "done"})
        assert await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t2, "after": t2_got["next"], "wait": True, "follow_turn": True}) == {"entries": [], "next": t2_got["next"], "ended": True}
    finally:
        await channel.close()
        unix_srv.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_held_transcript_via_independent_dashboard_reader_and_bounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    writer_thread = threading.current_thread()
    watch_threads: list[threading.Thread] = []
    active_watches = 0
    real_watched = run.watched if hasattr(select, "kqueue") else None

    @contextmanager
    def tracked_watched(spool: Any) -> Iterator[Any]:
        nonlocal active_watches
        watch_threads.append(threading.current_thread())
        active_watches += 1
        try:
            if real_watched is not None:
                with real_watched(spool) as raw_wake:
                    yield raw_wake
            else:
                async def tick() -> None:
                    await asyncio.sleep(0.01)

                yield tick
        finally:
            active_watches -= 1

    monkeypatch.setattr(run, "watched", tracked_watched)
    monkeypatch.setattr(web, "HOLD_WAIT", 2.0)
    monkeypatch.setattr(web, "MAX_HELD_TRANSCRIPTS", 2)

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        p = tmp_path / f"ind-{rid}.jsonl"
        p.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        return "run.started", rid, {"host": "local", "stream": str(p), "pid": 1}

    executors = {k: noop for k in ("run.follow", "run.stop", "run.steer", "lane.stop", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
    store = log.DriveLog(tmp_path / "ind.db")
    drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
    channel = web.Web(drives)
    sock = tmp_path / "ind.sock"
    unix_srv = await drives.listen(sock)
    urls = await channel.listen(port=0)
    http_port = int(urls[0].rsplit(":", 1)[1].rstrip("/"))
    try:
        da = drives.open("drive-a")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        while pending := [t for t in da.running if not t.done()]:
            await asyncio.gather(*pending)
        run_a = next(r.id for r in da.state.live(Run) if r.role == "builder")
        stream_a = Path(da.state[run_a].stream)
        cur = (await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": 0}))["next"]

        # 1. Held follow over ccu.sock runs on independent ccu-web-reader thread, NOT writer loop.
        watch_threads.clear()
        waiter = asyncio.create_task(
            unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": cur, "wait": True})
        )
        for _ in range(50):
            if watch_threads:
                break
            await asyncio.sleep(0.01)
        assert watch_threads and all(t is not writer_thread and t.name == "ccu-web-reader" for t in watch_threads)
        with stream_a.open("ab") as f:
            f.write((json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "from reader"}]}}) + "\n").encode())
        got = await asyncio.wait_for(waiter, timeout=2.0)
        assert got["ended"] is False and [e["text"] for e in got["entries"]] == ["from reader"]
        cur = got["next"]

        # 2. Shared MAX_HELD_TRANSCRIPTS cap across terminal and browser, plus browser disconnect cleanup.
        _, w_sock = await asyncio.open_unix_connection(str(sock))
        w_sock.write(json.dumps({"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": cur, "wait": True}).encode() + b"\n")
        await w_sock.drain()
        _, w_http = await asyncio.open_connection("127.0.0.1", http_port)
        w_http.write(f"GET /api/run/{run_a}/transcript?drive=drive-a&after={cur}&wait=1 HTTP/1.1\r\nHost: 127.0.0.1:{http_port}\r\nX-CCU-Token: {channel.token}\r\n\r\n".encode())
        await w_http.drain()
        for _ in range(100):
            if channel._held_tx == 2:
                break
            await asyncio.sleep(0.01)
        assert channel._held_tx == 2
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": cur, "wait": True})
        assert (await http_get(http_port, f"/api/run/{run_a}/transcript?drive=drive-a&after={cur}&wait=1", {"X-CCU-Token": channel.token}))[0] == 429
        w_sock.close()
        w_http.close()
        await asyncio.gather(w_sock.wait_closed(), w_http.wait_closed())
        for _ in range(100):
            if active_watches == 0 and channel._held_tx == 0 and not channel._tx_waiters:
                break
            await asyncio.sleep(0.01)
        assert active_watches == 0 and channel._held_tx == 0 and not channel._tx_waiters

        # 3. Bounded timeout returns cleanly without hanging and releases watchers.
        monkeypatch.setattr(web, "HOLD_WAIT", 0.25)
        timed = await asyncio.wait_for(
            unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": cur, "wait": True}),
            timeout=2.0,
        )
        assert timed == {"entries": [], "next": cur, "ended": False} and active_watches == 0

        # 4. HTTP held follow wakes on run.ended and runs on ccu-web-reader; no-reader refuses held wait.
        monkeypatch.setattr(web, "HOLD_WAIT", 2.0)
        watch_threads.clear()
        http_waiter = asyncio.create_task(
            http_get(http_port, f"/api/run/{run_a}/transcript?drive=drive-a&after={cur}&wait=1", {"X-CCU-Token": channel.token})
        )
        for _ in range(50):
            if watch_threads:
                break
            await asyncio.sleep(0.01)
        assert watch_threads and all(t is not writer_thread and t.name == "ccu-web-reader" for t in watch_threads)
        da.submit("run.ended", run_a, {"outcome": "ok"})
        code_h, body_h = await asyncio.wait_for(http_waiter, timeout=2.0)
        assert code_h == 200 and json.loads(body_h) == {"entries": [], "next": cur, "ended": True}
        assert active_watches == 0 and not channel._tx_waiters
        drives.reader = None
        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": run_a, "after": cur, "wait": True})
    finally:
        await channel.close()
        unix_srv.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()


@pytest.mark.anyio
async def test_idle_follow_turn_reads_stay_constant_at_one_vs_hundred(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from cc_unichat.model import Lane

    monkeypatch.setattr(web, "HOLD_WAIT", 5.0)
    monkeypatch.setattr(web, "MAX_HELD_TRANSCRIPTS", 128)
    if not hasattr(select, "kqueue"):
        @contextmanager
        def linux_watched(_spool: Any) -> Iterator[Any]:
            async def never() -> None:
                await asyncio.Future()

            yield never

        monkeypatch.setattr(run, "watched", linux_watched)

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def measure(n: int) -> dict[str, int]:
        async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
            rid = effect.data["run"]
            p = tmp_path / f"scale-{n}-{rid}.jsonl"
            p.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
            return "run.started", rid, {"host": "local", "stream": str(p), "pid": 1}

        executors = {k: noop for k in ("run.follow", "run.stop", "run.steer", "lane.stop", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
        store = log.DriveLog(tmp_path / f"scale-{n}.db")
        drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
        try:
            da = drives.open("drive-a")
            da.submit("lane.configured", "lane-a", {"channel": "C1"})
            da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Scale", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
            await drives.respond({"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "init", "request_id": f"init-{n}"}})
            while pending := [t for t in da.running if not t.done()]:
                await asyncio.gather(*pending)
            t1 = da.state["lane-a"].run
            assert t1 is not None
            da.submit("run.ended", t1, {"outcome": "ok"})
            if n > 1:
                extra = [
                    Run(id=f"run-0.h{i:03d}", wait=None, role="owner", about="lane-a", lane="lane-a", outcome="ok", finished=100.0)
                    for i in range(n - 1)
                ] + [
                    Lane(id=f"lane-extra-{i}", wait=None, channel=f"C{i + 10}")
                    for i in range(n - 1)
                ] + [
                    Ask(id=f"ask-0.e{i:03d}", wait=None, lane=f"lane-extra-{i}", words=f"extra {i}", source=f"C1/{i}")
                    for i in range(n - 1)
                ]
                before = da.state
                after = before.put(*extra)
                with store._tx():
                    store.persist("drive-a", before, after, {}, full=True)
                da.state = after
            run_w = next(r.id for r in da.state.live(Run) if r.role == "builder")
            t1_cur = (await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t1, "after": 0}))["next"]
            w_cur = (await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": run_w, "after": 0}))["next"]

            channel = web.Web(drives)
            await channel.listen(port=0)
            assert channel._loop is not None
            reader_loop = channel._loop
            try:
                async def on_reader(fn: Callable[[], Any]) -> Any:
                    async def _run() -> Any:
                        return fn()

                    return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(_run(), reader_loop))

                async def wait_waiters(want_coord: int, want_worker: int = 0) -> None:
                    end = asyncio.get_running_loop().time() + 3.0
                    while True:
                        vals = await on_reader(lambda: list(channel._tx_waiters.get("drive-a", {}).values()))
                        if vals.count("") == want_coord and len(vals) == want_coord + want_worker:
                            return
                        assert asyncio.get_running_loop().time() < end
                        await asyncio.sleep(0.01)

                followers = [
                    asyncio.create_task(
                        drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t1, "after": t1_cur, "wait": True, "follow_turn": True})
                    )
                    for _ in range(n)
                ]
                w_waiter = asyncio.create_task(
                    drives.respond({"drive": "drive-a", "kind": "transcript", "subject": run_w, "after": w_cur, "wait": True})
                )
                await wait_waiters(n, 1)

                traced: list[str] = []
                await on_reader(lambda: channel._ro_store.db.set_trace_callback(traced.append))  # type: ignore[union-attr]
                try:
                    traced.clear()
                    da.submit("run.alive", run_w, {"progress": "working", "read": 1})
                    await on_reader(lambda: None)
                    await asyncio.sleep(0.02)
                    alive_q = len(traced)
                    assert all(not f.done() for f in followers) and not w_waiter.done()

                    traced.clear()
                    da.submit("run.ended", run_w, {"outcome": "ok"})
                    while pending := [t for t in da.running if not t.done()]:
                        await asyncio.gather(*pending)
                    t2 = da.state["lane-a"].run
                    assert t2 is not None and t2 != t1
                    assert await asyncio.wait_for(w_waiter, 2.0) == {"entries": [], "next": w_cur, "ended": True}
                    got2 = await asyncio.wait_for(asyncio.gather(*followers), 2.0)
                    assert all(r == {"entries": [], "next": t1_cur, "ended": True, "next_run": t2} for r in got2)
                    await on_reader(lambda: None)
                    worker_and_turn_q = len(traced)

                    da.submit("run.ended", t2, {"outcome": "ok"})
                    t2_cur = (await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t2, "after": 0}))["next"]
                    followers2 = [
                        asyncio.create_task(
                            drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t2, "after": t2_cur, "wait": True, "follow_turn": True})
                        )
                        for _ in range(n)
                    ]
                    await wait_waiters(n)
                    traced.clear()
                    await drives.respond({"drive": "drive-a", "kind": "steer", "subject": "lane-a", "data": {"text": "go", "request_id": f"sc-{n}"}})
                    while pending := [t for t in da.running if not t.done()]:
                        await asyncio.gather(*pending)
                    t3 = da.state["lane-a"].run
                    assert t3 is not None and t3 != t2
                    got3 = await asyncio.wait_for(asyncio.gather(*followers2), 2.0)
                    assert all(r == {"entries": [], "next": t2_cur, "ended": True, "next_run": t3} for r in got3)
                    steer_q = len(traced)

                    da.submit("run.ended", t3, {"outcome": "ok"})
                    t3_cur = (await drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t3, "after": 0}))["next"]
                    stop_followers = [
                        asyncio.create_task(
                            drives.respond({"drive": "drive-a", "kind": "transcript", "subject": t3, "after": t3_cur, "wait": True, "follow_turn": True})
                        )
                        for _ in range(n)
                    ]
                    await wait_waiters(n)
                    traced.clear()
                    da.submit("lane.stopped", "lane-a", {"why": "done"})
                    stopped_got = await asyncio.wait_for(asyncio.gather(*stop_followers), 2.0)
                    assert all(r == {"entries": [], "next": t3_cur, "ended": True} for r in stopped_got)
                    stop_q = len(traced)
                finally:
                    await on_reader(lambda: channel._ro_store.db.set_trace_callback(None))  # type: ignore[union-attr]
            finally:
                await channel.close()
            return {"alive": alive_q, "worker_and_turn": worker_and_turn_q, "steer": steer_q, "stop": stop_q}
        finally:
            for d in drives.daemons.values():
                if d.timer is not None:
                    d.timer.cancel()
                for task in list(d.running):
                    task.cancel()
            store.db.close()

    m1, m100 = await measure(1), await measure(100)
    assert m1 == m100 and m1["worker_and_turn"] > 0 and m1["alive"] == m1["steer"] == m1["stop"] == 0


def test_transcript_extracts_prompt_text_from_ccu_json_envelopes(tmp_path: Path) -> None:
    stream = tmp_path / "prompts.jsonl"
    worker_env = json.dumps(
        {
            "now": "Tue Dec 29, 8:26 PM PST",
            "events": [],
            "projection": {"subject": {"id": "task-9", "brief": "Fix refresh sk-secret1234567890"}},
        }
    ) + "Trailing hook instructions"
    steer_env = json.dumps(
        {
            "now": "Tue Dec 29, 8:27 PM PST",
            "events": [{"seq": 5, "kind": "cci.record", "subject": "cci:m", "data": {"text": "Ship follow-up"}}],
            "projection": {"subject": {"id": "lane-a", "brief": "Whole lane brief"}},
        }
    )
    ended_env = json.dumps(
        {
            "now": "Tue Dec 29, 8:28 PM PST",
            "events": [{"seq": 6, "kind": "run.ended", "subject": "run-5", "data": {"outcome": "ok"}}],
        }
    )
    empty_resumed = json.dumps({"now": "Tue Dec 29, 8:29 PM PST", "events": [], "session": {"context": 12}})
    rows = [
        {"type": "ccu.start", "driver": pi.DRIVER},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": worker_env}]}},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": steer_env}]}},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": ended_env}]}},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": empty_resumed}]}},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": '{"plain":"json"}'}]}},
        {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": "Plain prompt"}]}},
    ]
    stream.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    out = run.transcript(stream, after=0)
    assert [(e["role"], e["text"]) for e in out["entries"]] == [
        ("user", "Fix refresh …"),
        ("user", "Ship follow-up"),
        ("user", "run.ended run-5 (ok)"),
        ("user", '{"plain":"json"}'),
        ("user", "Plain prompt"),
    ]
    dumped = json.dumps(out)
    assert "Trailing hook instructions" not in dumped and "Whole lane brief" not in dumped and "sk-secret" not in dumped


@pytest.mark.anyio
async def test_workers_changed_wake_and_delayed_stream_without_stall(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if not hasattr(select, "kqueue"):
        @contextmanager
        def linux_watched(spool: Any) -> Iterator[Any]:
            fd = spool if isinstance(spool, int) else spool.fileno()
            st0 = os.fstat(fd)
            seen = [(st0.st_size, st0.st_mtime_ns, st0.st_nlink)]

            async def wake() -> None:
                while True:
                    st = os.fstat(fd)
                    cur = (st.st_size, st.st_mtime_ns, st.st_nlink)
                    if cur != seen[0]:
                        seen[0] = cur
                        return
                    await asyncio.sleep(0.01)

            yield wake

        monkeypatch.setattr(run, "watched", linux_watched)

    monkeypatch.setattr(web, "HOLD_WAIT", 30.0)
    delayed_paths: dict[str, Path] = {}

    async def noop(_id: str, _effect: Effect, _state: State) -> None:
        return None

    async def start_run(_id: str, effect: Effect, _state: State) -> tuple[str, str, dict[str, Any]]:
        rid = effect.data["run"]
        p = tmp_path / f"remote-{rid}.jsonl"
        if effect.data.get("role") == "owner":
            p.write_text(json.dumps({"type": "ccu.start", "host": "local"}) + "\n")
        else:
            delayed_paths[rid] = p
        return "run.started", rid, {"host": "box-1", "stream": str(p), "pid": 1}

    executors = {k: noop for k in ("run.follow", "run.stop", "run.steer", "lane.stop", "publish", "react", "judge", "title", "cci.follow", "cci.reads", "operator.tell")} | {"run.start": start_run}
    store = log.DriveLog(tmp_path / "wk.db")
    drives = Drives(store, executors, now=lambda: 100.0, slots=PhysicalSlots(local=4, boxes=2))
    channel = web.Web(drives)
    sock = tmp_path / "wk.sock"
    unix_srv = await drives.listen(sock)
    await channel.listen(port=0)

    async def settle_all() -> None:
        while pending := [t for d in drives.daemons.values() for t in d.running if not t.done()]:
            await asyncio.gather(*pending)

    try:
        da = drives.open("drive-a")
        da.submit("lane.configured", "lane-a", {"channel": "C1"})
        da.submit("drive.started", "lane-a", {"drive": {"deliverable": "Alpha", "items": [{"id": "w1", "worker": "builder", "brief": "a1"}]}})
        await settle_all()
        w1 = next(r.id for r in da.state.live(Run) if r.role == "builder")
        p1 = delayed_paths[w1]
        assert not p1.exists()

        assert "refused" in await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": w1, "after": 0, "wait": True, "workers": "bad"})

        wait_missing = asyncio.create_task(unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": w1, "after": 0, "wait": True}))
        await asyncio.sleep(0.05)
        assert not wait_missing.done()
        p1.write_text(
            json.dumps({"type": "ccu.start", "host": "box-1"}) + "\n"
            + json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "remote wave 1"}]}}) + "\n"
        )
        got1 = await asyncio.wait_for(wait_missing, 2.0)
        assert got1["ended"] is False and [e["text"] for e in got1["entries"]] == ["remote wave 1"]

        da_ask = next(a.id for a in da.state.live(Ask) if a.mail)
        coord_wait = asyncio.create_task(
            unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": "", "after": 0, "wait": True, "follow_turn": True, "workers": [w1]})
        )
        await asyncio.sleep(0.05)
        da.submit("run.alive", w1, {"progress": "still working"})
        await asyncio.sleep(0.05)
        assert not coord_wait.done()
        da.submit("task", da_ask, {"role": "builder", "brief": "second worker"})
        await settle_all()
        cw = await asyncio.wait_for(coord_wait, 2.0)
        assert cw == {"entries": [], "next": 0, "ended": True, "waiting": True, "workers_changed": True}

        w2 = next(r.id for r in da.state.live(Run) if r.role == "builder" and r.id != w1)
        da.submit("run.ended", w1, {"outcome": "ok"})
        await settle_all()
        t1 = da.state["lane-a"].run
        assert t1 is not None
        t1_cur = (await unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": 0}))["next"]
        active_wait = asyncio.create_task(
            unix_rpc(sock, {"drive": "drive-a", "kind": "transcript", "subject": t1, "after": t1_cur, "wait": True, "workers": [w2]})
        )
        await asyncio.sleep(0.05)
        da.submit("run.ended", w2, {"outcome": "ok"})
        aw = await asyncio.wait_for(active_wait, 2.0)
        assert aw == {"entries": [], "next": t1_cur, "ended": False, "workers_changed": True}
    finally:
        await channel.close()
        unix_srv.close()
        for d in drives.daemons.values():
            if d.timer is not None:
                d.timer.cancel()
            for task in list(d.running):
                task.cancel()
        store.db.close()
