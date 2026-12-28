from __future__ import annotations

import asyncio
import json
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
