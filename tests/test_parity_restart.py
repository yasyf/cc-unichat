"""Focused parity & restart proofs for Slack taps, missed schedules, merged config, stop-lane, and change cards."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import signal
import subprocess
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import changes, config, effects, hosts, intake, log, picture, reduce, slack, spend, web, webhook
from cc_unichat.daemon import Drives
from cc_unichat.model import OWNER, Ask, Decision, Effect, Lane, Post, Run, State, Task, Undo, Wait
from ccu import cli
from tests.test_config import git, layers, published

_ = layers

H1 = "a" * 40
H2 = "b" * 40
H3 = "c" * 40
H4 = "d" * 40


async def _noop(*_: Any, **__: Any) -> None:
    return None


async def _settle(dr: Drives, *, turns: int = 30) -> None:
    for _ in range(turns):
        tasks = [t for t in dr.tasks if not t.done()] + [
            t for dm in dr.daemons.values() for t in dm.running if not t.done()
        ]
        if not tasks:
            await asyncio.sleep(0)
            tasks = [t for t in dr.tasks if not t.done()] + [
                t for dm in dr.daemons.values() for t in dm.running if not t.done()
            ]
            if not tasks:
                return
        await asyncio.gather(*tasks, return_exceptions=True)


async def _stop_drives(dr: Drives, server: asyncio.Server | None = None) -> None:
    if server is not None:
        server.close()
        await server.wait_closed()
    await dr.close()
    dr.store.db.close()


async def _sock_rpc(sock: Path, request: Mapping[str, Any]) -> dict[str, Any]:
    reader, writer = await asyncio.open_unix_connection(str(sock))
    try:
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        raw = await reader.readline()
        return json.loads(raw.decode())
    finally:
        writer.close()
        await writer.wait_closed()


def _tap_frame(
    frame_id: str, action_id: str, value: str, *, channel: str, ref: str, user: str = "U1"
) -> dict[str, Any]:
    return {
        "id": frame_id,
        "kind": "tap",
        "user": user,
        "channel": channel,
        "link": ref,
        "action_id": action_id,
        "value": value,
    }


@pytest.mark.anyio
async def test_slack_reply_once_two_drives_taps_queued_while_down_and_redelivered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """slack-reply.once: option/Undo/Merge/Hold taps queued while down & redelivered apply once to owning drive only."""
    monkeypatch.setitem(changes.REPOS, "acme/a", changes.Repo("acme/a", {"approval": True}))
    monkeypatch.setitem(changes.REPOS, "acme/b", changes.Repo("acme/b", {"approval": True}))
    db_path = tmp_path / "drives.db"
    now = 1_700_000_000.0
    execs = dict.fromkeys(effects.EXECUTORS, _noop)

    def seed_drive(store: log.DriveLog, dr_id: str, ln_id: str, ch_id: str, repo: str, h_m: str, h_h: str) -> None:
        opt_doc = {
            "title": f"Pick {dr_id}",
            "blocks": [{"kind": "options", "options": [{"label": "Alpha"}, {"label": "Beta"}]}],
        }
        pr_m, pr_h = f"{repo}#1", f"{repo}#2"
        app_m, app_h = f"{pr_m}@{h_m[:7]}", f"{pr_h}@{h_h[:7]}"
        opts = {"kind": "options", "options": [{"label": changes.APPROVE}, {"label": changes.HOLD}]}
        app_doc_m = {"blocks": [{"kind": "change", "change": pr_m}, opts]}
        app_doc_h = {"blocks": [{"kind": "change", "change": pr_h}, opts]}
        base_ref = f"https://slack.example/archives/{ch_id}"
        subs = [
            Lane(id=ln_id, wait=None, channel=ch_id, asks=frozenset({dr_id})),
            Ask(id=dr_id, wait=OWNER, words=f"work {dr_id}", source=f"{ch_id}/1", lane=ln_id),
            Decision(id=f"dec-opt-{dr_id}", wait=OWNER, ask=dr_id, lane=ln_id, doc=opt_doc),
            Post(
                id=f"post-opt-{dr_id}",
                wait=None,
                about=f"dec-opt-{dr_id}",
                channel=ch_id,
                doc=opt_doc,
                ref=f"{base_ref}/p10",
                at=now - 50.0,
            ),
            Decision(
                id=f"dec-undo-{dr_id}",
                wait=None,
                ask=dr_id,
                lane=ln_id,
                doc=opt_doc,
                answer="Beta",
                answered_at=now - 30.0,
                answer_seq=5,
            ),
            Undo(id=f"undo-dec-undo-{dr_id}", wait=Wait(deadline=now + 500.0), decision=f"dec-undo-{dr_id}"),
            Post(
                id=f"post-undo-{dr_id}",
                wait=None,
                about=f"dec-undo-{dr_id}",
                channel=ch_id,
                doc=opt_doc,
                ref=f"{base_ref}/p11",
                at=now - 40.0,
            ),
            changes.Change(
                id=pr_m,
                wait=OWNER,
                repo=repo,
                number=1,
                ask=dr_id,
                lane=ln_id,
                head=h_m,
                read=h_m,
                graded=h_m,
                active=now - 20.0,
                title=f"Merge {dr_id}",
                verdict="green",
                fresh=True,
                ready=True,
                approval=app_m,
            ),
            changes.Approval(id=app_m, wait=OWNER, ask=dr_id, lane=ln_id, change=pr_m, doc=app_doc_m),
            Post(
                id=f"post-{app_m}",
                wait=None,
                about=app_m,
                channel=ch_id,
                doc=app_doc_m,
                ref=f"{base_ref}/p12",
                at=now - 15.0,
            ),
            changes.Change(
                id=pr_h,
                wait=OWNER,
                repo=repo,
                number=2,
                ask=dr_id,
                lane=ln_id,
                head=h_h,
                read=h_h,
                graded=h_h,
                active=now - 20.0,
                title=f"Hold {dr_id}",
                verdict="green",
                fresh=True,
                ready=True,
                approval=app_h,
            ),
            changes.Approval(id=app_h, wait=OWNER, ask=dr_id, lane=ln_id, change=pr_h, doc=app_doc_h),
            Post(
                id=f"post-{app_h}",
                wait=None,
                about=app_h,
                channel=ch_id,
                doc=app_doc_h,
                ref=f"{base_ref}/p13",
                at=now - 10.0,
            ),
        ]
        st = replace(State().put(*subs), seq=10)
        store.db.execute("begin immediate")
        with store.db:
            store.persist(dr_id, State(), st, {}, full=True)

    store0 = log.DriveLog(db_path)
    seed_drive(store0, "ask-a", "lane-a", "Ca", "acme/a", H1, H2)
    seed_drive(store0, "ask-b", "lane-b", "Cb", "acme/b", H3, H4)
    dr_down = Drives(store0, execs, now=lambda: now)
    for dm in dr_down.daemons.values():
        dm.ready = False
    app_m_a, app_h_a = f"acme/a#1@{H1[:7]}", f"acme/a#2@{H2[:7]}"
    ca_ref = "https://slack.example/archives/Ca"
    frames = [
        _tap_frame(
            "fr-opt-a",
            f"ccu:{slack.wire('dec-opt-ask-a')}:0",
            json.dumps({"id": "dec-opt-ask-a", "label": "Alpha"}),
            channel="Ca",
            ref=f"{ca_ref}/p10",
        ),
        _tap_frame(
            "fr-undo-a",
            f"ccu:{slack.wire('dec-undo-ask-a')}:undo",
            json.dumps({"id": "dec-undo-ask-a", "label": "Undo"}),
            channel="Ca",
            ref=f"{ca_ref}/p11",
        ),
        _tap_frame(
            "fr-merge-a",
            f"ccu:{slack.wire(app_m_a)}:0",
            json.dumps({"id": app_m_a, "label": changes.APPROVE, "head": H1}),
            channel="Ca",
            ref=f"{ca_ref}/p12",
        ),
        _tap_frame(
            "fr-hold-a",
            f"ccu:{slack.wire(app_h_a)}:1",
            json.dumps({"id": app_h_a, "label": changes.HOLD, "head": H2}),
            channel="Ca",
            ref=f"{ca_ref}/p13",
        ),
    ]
    for _dup in range(2):
        for frame in frames:
            ev = intake.event_of(frame, "U1")
            assert ev is not None
            assert dr_down.route_event(*ev) is True
    assert dr_down.daemons["ask-a"].state["dec-opt-ask-a"].open is True
    queued_a = dr_down.daemons["ask-a"].log.queued(limit=20)
    assert len(queued_a) == 4
    assert [row[3]["frame"] for row in queued_a] == ["fr-opt-a", "fr-undo-a", "fr-merge-a", "fr-hold-a"]
    assert dr_down.daemons["ask-b"].log.queued(limit=20) == []
    await _stop_drives(dr_down)

    enqueued_heads: list[tuple[str, str]] = []
    published_posts: list[str] = []

    async def rec_enqueue(_id: str, eff: Effect, _st: State) -> None:
        enqueued_heads.append((eff.data["change"], eff.data["head"]))

    async def rec_publish(_id: str, eff: Effect, st: State) -> tuple[str, str, dict[str, Any]]:
        pid = eff.data["post"]
        published_posts.append(pid)
        return "post.published", pid, {"ref": st[pid].ref or f"https://slack.example/archives/Ca/{pid}", "drawn": {}}

    store1 = log.DriveLog(db_path)
    dr_up = Drives(
        store1,
        execs | {"enqueue": rec_enqueue, "publish": rec_publish},
        now=lambda: now + 5.0,
    )
    try:
        for dm in dr_up.daemons.values():
            dm.ready = True
        dr_up.started()
        dr_up.resume()
        await _settle(dr_up)

        # Snapshot applied state & effects after initial restart drain (each of the 4 taps applied once).
        st_a_first = dr_up.daemons["ask-a"].state
        pub_count_first = len(published_posts)
        assert st_a_first["dec-opt-ask-a"].answer == "Alpha" and not st_a_first["dec-opt-ask-a"].open
        assert st_a_first["dec-undo-ask-a"].open is True and st_a_first["dec-undo-ask-a"].answer is None
        assert st_a_first[app_m_a].answer == changes.APPROVE and st_a_first["acme/a#1"].approved == H1
        assert (
            st_a_first[app_h_a].answer == changes.HOLD
            and st_a_first["acme/a#2"].approved is None
            and st_a_first["acme/a#2"].held
        )
        assert enqueued_heads == [("acme/a#1", H1)]
        ev_a_first = store1.of("ask-a").events(after=0)
        assert [e.subject for e in ev_a_first if e.kind == "decision.answered"] == ["dec-opt-ask-a", app_m_a, app_h_a]
        assert [e.subject for e in ev_a_first if e.kind == "decision.undone"] == ["dec-undo-ask-a"]
        first_seqs = (
            st_a_first["dec-opt-ask-a"].answer_seq,
            st_a_first[app_m_a].answer_seq,
            st_a_first[app_h_a].answer_seq,
        )

        # Redeliver all 4 frames again after restart: ready-path heard guard must emit zero events, state changes, effects, or watcher notifications.
        redeliv_watched: list[tuple[str, str, str]] = []
        dr_up.watchers.append(lambda dr_id, _b, _a, ev: redeliv_watched.append((dr_id, ev.kind, ev.subject)))
        for frame in frames:
            ev = intake.event_of(frame, "U1")
            assert ev is not None
            assert dr_up.route_event(*ev) is True
        await _settle(dr_up)

        st_a = dr_up.daemons["ask-a"].state
        st_b = dr_up.daemons["ask-b"].state
        assert redeliv_watched == []
        assert st_a.subjects == st_a_first.subjects
        assert (
            st_a["dec-opt-ask-a"].answer_seq,
            st_a[app_m_a].answer_seq,
            st_a[app_h_a].answer_seq,
        ) == first_seqs
        assert enqueued_heads == [("acme/a#1", H1)]
        assert len(published_posts) == pub_count_first
        for fid in ("fr-opt-a", "fr-undo-a", "fr-merge-a", "fr-hold-a"):
            assert f"heard:{fid}" in st_a.subjects
            assert f"heard:{fid}" not in st_b.subjects

        ev_a = store1.of("ask-a").events(after=0)
        assert [e.subject for e in ev_a if e.kind == "decision.answered"] == ["dec-opt-ask-a", app_m_a, app_h_a]
        assert [e.subject for e in ev_a if e.kind == "decision.undone"] == ["dec-undo-ask-a"]
        assert len(ev_a) == len(ev_a_first)

        ev_b = store1.of("ask-b").events(after=0)
        assert not [e for e in ev_b if e.kind in ("decision.answered", "decision.undone")]
        assert st_b["dec-opt-ask-b"].open is True
        assert st_b["dec-undo-ask-b"].answer == "Beta" and not st_b["dec-undo-ask-b"].open
        assert st_b[f"acme/b#1@{H3[:7]}"].open is True and st_b[f"acme/b#2@{H4[:7]}"].open is True
    finally:
        await _stop_drives(dr_up)


@pytest.mark.anyio
async def test_schedule_missed_overdue_undo_and_publish_lease_fire_once_in_order_on_startup(tmp_path: Path) -> None:
    """schedule.missed: overdue publish lease & Undo fire once in order on ask-1 only; unrelated ask-2 stays intact."""
    db_path, sock = tmp_path / "drives.db", tmp_path / "ccu.sock"
    t0, t_boot = 1_000.0, 1_700.0
    opt_doc = {
        "title": "Confirm",
        "blocks": [{"kind": "options", "options": [{"label": "Option A"}, {"label": "Option B"}]}],
    }
    info_doc = {"title": "Pending card", "blocks": [{"kind": "text", "text": "retry publish"}]}

    store0 = log.DriveLog(db_path)
    st0 = replace(
        State().put(
            Lane(id="lane-a", wait=None, channel="C1", asks=frozenset({"ask-1"})),
            Ask(id="ask-1", wait=OWNER, words="scheduled work", source="C1/1", lane="lane-a"),
            Post(
                id="post-lease",
                wait=Wait(deadline=t0 + 10.0),
                about="ask-1",
                channel="C1",
                doc=info_doc,
                at=t0 - 100.0,
                tries=1,
                draft=False,
                ref=None,
            ),
            Decision(
                id="dec-1",
                wait=None,
                ask="ask-1",
                lane="lane-a",
                doc=opt_doc,
                answer="Option A",
                answered_at=t0 - 500.0,
                answer_seq=5,
            ),
            Undo(id="undo-dec-1", wait=Wait(deadline=t0 + 20.0), decision="dec-1"),
            Post(
                id="post-dec-1",
                wait=None,
                about="dec-1",
                channel="C1",
                doc=opt_doc,
                ref="https://slack.example/archives/C1/p5",
                at=t0 - 510.0,
            ),
        ),
        seq=10,
    )
    st_other = replace(
        State().put(
            Lane(id="lane-b", wait=None, channel="C2", asks=frozenset({"ask-2"})),
            Ask(id="ask-2", wait=OWNER, words="unrelated drive", source="C2/1", lane="lane-b"),
            Post(
                id="post-future-2",
                wait=Wait(deadline=t_boot + 600.0),
                about="ask-2",
                channel="C2",
                doc=info_doc,
                at=t0 - 50.0,
                tries=1,
                draft=False,
                ref=None,
            ),
            Decision(
                id="dec-2",
                wait=None,
                ask="ask-2",
                lane="lane-b",
                doc=opt_doc,
                answer="Option B",
                answered_at=t_boot - 10.0,
                answer_seq=6,
            ),
            Undo(id="undo-dec-2", wait=Wait(deadline=t_boot + 600.0), decision="dec-2"),
            Post(
                id="post-dec-2",
                wait=None,
                about="dec-2",
                channel="C2",
                doc=opt_doc,
                ref="https://slack.example/archives/C2/p6",
                at=t_boot - 20.0,
            ),
        ),
        seq=10,
    )
    store0.db.execute("begin immediate")
    with store0.db:
        store0.persist("ask-1", State(), st0, {}, full=True)
        store0.persist("ask-2", State(), st_other, {}, full=True)
    store0.db.close()

    published_posts: list[str] = []

    async def fake_publish(_id: str, eff: Effect, st: State) -> tuple[str, str, dict[str, Any]]:
        pid = eff.data["post"]
        published_posts.append(pid)
        return "post.published", pid, {"ref": st[pid].ref or f"https://slack.example/archives/C1/{pid}", "drawn": {}}

    execs = dict.fromkeys(effects.EXECUTORS, _noop) | {"publish": fake_publish}
    store1 = log.DriveLog(db_path)
    dr = Drives(store1, execs, now=lambda: t_boot)
    server = None
    try:
        for dm in dr.daemons.values():
            dm.ready = True
        dr.started()
        ev2_after_start = len(store1.of("ask-2").events(after=0))
        server = await dr.listen(sock)
        for _ in range(40):
            await asyncio.sleep(0.01)
            fired = [e for e in store1.of("ask-1").events(after=0) if e.kind == "deadline.fired"]
            if len(fired) >= 2 and len(published_posts) >= 2:
                break
        await _settle(dr)

        fired = [e for e in store1.of("ask-1").events(after=0) if e.kind == "deadline.fired"]
        assert [(e.subject, e.data["deadline"]) for e in fired] == [
            ("post-lease", t0 + 10.0),
            ("undo-dec-1", t0 + 20.0),
        ]
        assert published_posts == ["post-lease", "post-dec-1"]
        st1 = dr.daemons["ask-1"].state
        assert st1["post-lease"].ref == "https://slack.example/archives/C1/post-lease"
        assert st1["undo-dec-1"].open is False

        ch = web.Web(dr)
        try:
            code_u, raw_u = await ch.act({"action": "undo:dec-1", "answer_seq": 5}, True, dr.daemons["ask-1"])
        finally:
            await ch.close()
        assert code_u == 409
        assert json.loads(raw_u.partition(b"\r\n\r\n")[2]) == {"error": reduce.UNDO_PASSED}
        late_slack = intake.event_of(
            _tap_frame(
                "fr-late-undo",
                f"ccu:{slack.wire('dec-1')}:undo",
                json.dumps({"id": "dec-1", "label": "Undo"}),
                channel="C1",
                ref="https://slack.example/archives/C1/p5",
            ),
            "U1",
        )
        assert late_slack is not None and dr.route_event(*late_slack) is True
        assert dr.daemons["ask-1"].state["dec-1"].answer == "Option A"
        assert dr.daemons["ask-1"].state["dec-1"].open is False

        await asyncio.sleep(0.05)
        assert len([e for e in store1.of("ask-1").events(after=0) if e.kind == "deadline.fired"]) == 2

        # Unrelated drive ask-2: zero cross-drive deadline firings, publishes, or undo/state mutations.
        ev2 = store1.of("ask-2").events(after=0)
        assert len(ev2) == ev2_after_start
        assert not [e for e in ev2 if e.kind in ("deadline.fired", "post.published", "decision.undone")]
        st2 = dr.daemons["ask-2"].state
        assert st2["post-future-2"].open is True and st2["post-future-2"].ref is None
        assert st2["post-future-2"].wait.deadline == t_boot + 600.0
        assert st2["undo-dec-2"].open is True and st2["undo-dec-2"].wait.deadline == t_boot + 600.0
        assert st2["dec-2"].answer == "Option B" and st2["dec-2"].open is False
    finally:
        await _stop_drives(dr, server)


@pytest.mark.anyio
async def test_github_context_bad_merged_config_keeps_old_one_operator_mail_across_restart_fixed_restarts_once(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """github.context: signed GitHub intake across 2 drives keeps old config, 1 mail on restart, fixed restarts 1x."""
    clone = published(tmp_path, "app", {"config.toml": '[budget]\nzone = "UTC"\n', "voice/gold.md": "# Old gold\n"})
    layers[0].write_text(f'[repos]\n"acme/app" = "{clone}"\n')
    source = tmp_path / "app-source"
    assert config.raw("voice/gold.md") == "# Old gold\n"

    killed: list[tuple[int, int]] = []
    monkeypatch.setattr(os, "kill", lambda pid, sig: killed.append((pid, sig)))

    tells: list[dict[str, Any]] = []

    async def fake_tell(_id: str, eff: Effect, _st: State) -> tuple[str, str, dict[str, Any]]:
        tells.append(dict(eff.data))
        return "operator.told", eff.data["about"], {}

    execs = dict.fromkeys(effects.EXECUTORS, _noop) | {
        "config.fetch": effects.EXECUTORS["config.fetch"],
        "operator.tell": fake_tell,
    }
    db_path, key = tmp_path / "drives.db", b"parity-webhook-secret"
    now = 1_700_000_000.0
    other_doc = {
        "title": "Unrelated?",
        "blocks": [{"kind": "options", "options": [{"label": "Keep"}, {"label": "Skip"}]}],
    }
    store0 = log.DriveLog(db_path)
    st_cfg = replace(
        State().put(
            Lane(id=hosts.META, wait=None, channel="Ccfg", asks=frozenset({"ask-cfg"})),
            Ask(
                id="ask-cfg",
                wait=OWNER,
                words="config drive",
                source="Ccfg/1",
                lane=hosts.META,
                mail="ccu-ask-cfg",
                operator="operator",
            ),
            spend.Budget(
                id=spend.BUDGET,
                wait=None,
                ceilings={"0": 400.0, "1": 200.0, "2": 100.0},
                meta=0.25,
                zone="UTC",
                scoped=True,
            ),
        ),
        seq=5,
    )
    st_other = replace(
        State().put(
            Lane(id="lane-other", wait=None, channel="Coth", asks=frozenset({"ask-other"})),
            Ask(
                id="ask-other",
                wait=OWNER,
                words="unrelated drive",
                source="Coth/1",
                lane="lane-other",
                mail="ccu-ask-other",
                operator="operator",
            ),
            Decision(id="dec-other", wait=OWNER, ask="ask-other", lane="lane-other", doc=other_doc),
            spend.Budget(
                id=spend.BUDGET,
                wait=None,
                ceilings={"0": 400.0, "1": 200.0, "2": 100.0},
                meta=0.0,
                zone="America/New_York",
                scoped=True,
            ),
        ),
        seq=5,
    )
    store0.db.execute("begin immediate")
    with store0.db:
        store0.persist("ask-cfg", State(), st_cfg, {}, full=True)
        store0.persist("ask-other", State(), st_other, {}, full=True)
    store0.db.close()

    async def send_merged_pr(port: int, guid: str, number: int, sha: str) -> int:
        body = json.dumps(
            {
                "action": "closed",
                "pull_request": {
                    "number": number,
                    "merged": True,
                    "state": "closed",
                    "title": f"config PR #{number}",
                    "body": "",
                    "head": {"sha": sha, "ref": f"cfg-{number}"},
                    "base": {"ref": "main"},
                    "merge_commit_sha": sha,
                },
                "repository": {"full_name": "acme/app"},
            }
        ).encode()
        sig = "sha256=" + hmac.new(key, body, hashlib.sha256).hexdigest()
        req = (
            f"POST /webhook HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"X-GitHub-Event: pull_request\r\nX-GitHub-Delivery: {guid}\r\n"
            f"X-Hub-Signature-256: {sig}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
        ).encode() + body
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(req)
            await writer.drain()
            head = await reader.readuntil(b"\r\n\r\n")
            return int(head.split(b" ", 2)[1])
        finally:
            writer.close()
            await writer.wait_closed()

    async def wait_intake(dr: Drives, want_merged: int) -> None:
        deadline = asyncio.get_running_loop().time() + 15.0
        while asyncio.get_running_loop().time() < deadline:
            n_merged = len([e for e in dr.store.of("ask-cfg").events(after=0) if e.kind == "config.merged"])
            idle = (
                not dr.store.has_deliveries()
                and dr.store.db.execute("select 1 from inbox limit 1").fetchone() is None
                and dr.store.db.execute("select 1 from outbox limit 1").fetchone() is None
                and not dr.tasks
                and not any(dm.running for dm in dr.daemons.values())
            )
            if n_merged >= want_merged and idle:
                await asyncio.sleep(0)
                return
            await asyncio.sleep(0.02)
        raise AssertionError(f"timed out waiting for {want_merged} config.merged deliveries to settle")

    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "Not/A_Real_Zone"\n')
    git(source, "commit", "-qam", "broken config")
    broken_full = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    broken_sha = subprocess.check_output(["git", "log", "-1", "--format=%h"], cwd=source, text=True).strip()

    store1 = log.DriveLog(db_path)
    dr1 = Drives(store1, execs, now=lambda: now)
    srv1 = None
    try:
        for dm in dr1.daemons.values():
            dm.ready = True
        dr1.started()
        dr1.resume()
        srv1 = await webhook.listen(dr1, key, port=0)
        ev_other_1 = len(store1.of("ask-other").events(after=0))
        assert await send_merged_pr(srv1.sockets[0].getsockname()[1], "gh-cfg-bad-1", 101, broken_full) == 200
        await wait_intake(dr1, 1)
        assert killed == []
        assert dr1.daemons["ask-cfg"].state[spend.BUDGET].zone == "UTC"
        assert len(tells) == 1 and tells[0]["kind"] == "problem" and tells[0]["drive"] == "ask-cfg"
        probs = [e for e in store1.of("ask-cfg").events(after=0) if e.kind == "problem"]
        assert len(probs) == 1
        want_msg = f"ccu kept the config it loaded: .claude/unichat/config.toml at {broken_sha} fails startup"
        assert want_msg in probs[0].data["words"]
        # Unrelated drive ask-other untouched by signed GitHub webhook delivery.
        ev_o1 = store1.of("ask-other").events(after=0)
        assert len(ev_o1) == ev_other_1
        assert not [e for e in ev_o1 if e.kind in ("config.merged", "problem", "github")]
        assert dr1.daemons["ask-other"].state["dec-other"].open is True
        assert dr1.daemons["ask-other"].state[spend.BUDGET].zone == "America/New_York"
    finally:
        if srv1 is not None:
            await srv1.wait_closed()
        await _stop_drives(dr1)

    (source / ".claude/unichat/voice/gold.md").write_text("# Updated gold\n")
    git(source, "commit", "-qam", "non-config change")
    gold_full = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()

    store2 = log.DriveLog(db_path)
    dr2 = Drives(store2, execs, now=lambda: now + 30.0)
    srv2 = None
    try:
        for dm in dr2.daemons.values():
            dm.ready = True
        dr2.started()
        dr2.resume()
        await _settle(dr2)
        srv2 = await webhook.listen(dr2, key, port=0)
        ev_other_2 = len(store2.of("ask-other").events(after=0))
        port2 = srv2.sockets[0].getsockname()[1]

        # Non-config merge across restart: still 1 operator mail total, 0 SIGTERM, ask-other untouched.
        assert await send_merged_pr(port2, "gh-cfg-gold-2", 102, gold_full) == 200
        await wait_intake(dr2, 2)
        assert len(tells) == 1
        assert killed == []
        assert dr2.daemons["ask-cfg"].state[spend.BUDGET].zone == "UTC"

        # Fixed config merge through real signed GitHub intake: restarts once (SIGTERM), then no second restart.
        (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "UTC"\n')
        git(source, "commit", "-qam", "fixed config")
        fixed_full = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
        assert await send_merged_pr(port2, "gh-cfg-fix-3", 103, fixed_full) == 200
        await wait_intake(dr2, 3)
        assert killed == [(os.getpid(), signal.SIGTERM)]

        assert await send_merged_pr(port2, "gh-cfg-dup-4", 104, fixed_full) == 200
        await wait_intake(dr2, 4)
        assert killed == [(os.getpid(), signal.SIGTERM)]
        assert len(tells) == 1

        # Unrelated drive ask-other still completely intact across all 4 signed webhook merges and restart.
        ev_o2 = store2.of("ask-other").events(after=0)
        assert len(ev_o2) == ev_other_2
        assert not [e for e in ev_o2 if e.kind in ("config.merged", "problem", "github")]
        assert dr2.daemons["ask-other"].state["dec-other"].open is True
        assert dr2.daemons["ask-other"].state[spend.BUDGET].zone == "America/New_York"
    finally:
        if srv2 is not None:
            await srv2.wait_closed()
        await _stop_drives(dr2)


@pytest.mark.anyio
async def test_command_stop_lane_real_socket_refuses_unrelated_preserves_card_and_undo_allows_own_and_child(
    tmp_path: Path,
) -> None:
    """command.stop-lane: real Unix socket refuses unrelated lane (no save/card/Undo loss), allows own & child."""
    db_path, sock = tmp_path / "drives.db", tmp_path / "ccu.sock"
    now = 1_700_000_000.0
    opt_doc = {"title": "Keep open", "blocks": [{"kind": "options", "options": [{"label": "Yes"}, {"label": "No"}]}]}

    store = log.DriveLog(db_path)
    st_a = replace(
        State().put(
            Lane(id="lane-a", wait=None, channel="Ca", asks=frozenset({"ask-a"}), run="run-owner-a"),
            Ask(id="ask-a", wait=OWNER, words="parent drive", source="Ca/1", lane="lane-a"),
            Run(id="run-owner-a", wait=OWNER, role="owner", about="lane-a", lane="lane-a", started=now - 20.0),
            Lane(
                id="lane-child",
                wait=None,
                channel="Cch",
                parent="lane-a",
                asks=frozenset({"ask-child"}),
                run="run-child",
            ),
            Ask(id="ask-child", wait=OWNER, words="child work", source="Cch/1", lane="lane-child", parent="ask-a"),
            Task(id="task-child", wait=OWNER, ask="ask-child", lane="lane-child", brief="child task"),
            Run(id="run-child", wait=OWNER, role="owner", about="lane-child", lane="lane-child", started=now - 10.0),
        ),
        seq=10,
    )
    st_b = replace(
        State().put(
            Lane(id="lane-b", wait=None, channel="Cb", asks=frozenset({"ask-b"})),
            Ask(id="ask-b", wait=OWNER, words="unrelated drive", source="Cb/1", lane="lane-b"),
            Decision(id="dec-open-b", wait=OWNER, ask="ask-b", lane="lane-b", doc=opt_doc),
            Post(
                id="post-open-b",
                wait=None,
                about="dec-open-b",
                channel="Cb",
                doc=opt_doc,
                ref="https://slack.example/archives/Cb/p1",
                at=now - 30.0,
            ),
            Decision(
                id="dec-undo-b",
                wait=None,
                ask="ask-b",
                lane="lane-b",
                doc=opt_doc,
                answer="Yes",
                answered_at=now - 15.0,
                answer_seq=8,
            ),
            Undo(id="undo-dec-undo-b", wait=Wait(deadline=now + 500.0), decision="dec-undo-b"),
            Post(
                id="post-undo-b",
                wait=None,
                about="dec-undo-b",
                channel="Cb",
                doc=opt_doc,
                ref="https://slack.example/archives/Cb/p2",
                at=now - 20.0,
            ),
        ),
        seq=10,
    )
    store.db.execute("begin immediate")
    with store.db:
        store.persist("ask-a", State(), st_a, {}, full=True)
        store.persist("ask-b", State(), st_b, {}, full=True)

    execs = dict.fromkeys(effects.EXECUTORS, _noop)
    dr = Drives(store, execs, now=lambda: now)
    server = None
    try:
        for dm in dr.daemons.values():
            dm.ready = True
        dr.started()
        server = await dr.listen(sock)
        seq_b_before = dr.daemons["ask-b"].state.seq
        seq_a_before = dr.daemons["ask-a"].state.seq

        bad_cross = await _sock_rpc(
            sock,
            {
                "kind": "lane.stopped",
                "subject": "lane-b",
                "drive": "ask-b",
                "data": {"why": "nope", "run": "run-owner-a"},
            },
        )
        assert "refused" in bad_cross
        assert dr.daemons["ask-b"].state.seq == seq_b_before
        assert dr.daemons["ask-b"].state["lane-b"].stopped is None
        assert dr.daemons["ask-b"].state["dec-open-b"].open is True
        assert dr.daemons["ask-b"].state["post-open-b"].gone is False
        assert dr.daemons["ask-b"].state["undo-dec-undo-b"].open is True

        bad_up = await _sock_rpc(
            sock,
            {
                "kind": "lane.stopped",
                "subject": "lane-a",
                "drive": "ask-a",
                "data": {"why": "nope", "run": "run-child"},
            },
        )
        assert "refused" in bad_up and "outside this run's lane" in bad_up["refused"]
        assert dr.daemons["ask-a"].state.seq == seq_a_before
        assert dr.daemons["ask-a"].state["lane-a"].stopped is None

        ok_child = await _sock_rpc(
            sock,
            {
                "kind": "lane.stopped",
                "subject": "lane-child",
                "drive": "ask-a",
                "data": {"why": "child finished", "run": "run-owner-a"},
            },
        )
        assert "seq" in ok_child and "refused" not in ok_child
        assert dr.daemons["ask-a"].state["lane-child"].stopped == "child finished"
        assert dr.daemons["ask-a"].state["task-child"].outcome == "stopped"

        ok_own = await _sock_rpc(
            sock,
            {
                "kind": "lane.stopped",
                "subject": "lane-a",
                "drive": "ask-a",
                "data": {"why": "own finished", "run": "run-owner-a"},
            },
        )
        assert "seq" in ok_own and "refused" not in ok_own
        assert dr.daemons["ask-a"].state["lane-a"].stopped == "own finished"
        assert dr.daemons["ask-b"].state.seq == seq_b_before
        assert dr.daemons["ask-b"].state["dec-open-b"].open is True
        assert dr.daemons["ask-b"].state["undo-dec-undo-b"].open is True
    finally:
        await _stop_drives(dr, server)


@pytest.mark.anyio
async def test_command_change_hold_beats_ready_staging_stored_persist_across_reopen_and_slack_card_display(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """command.change: --hold beats --ready (no Merge), --staging/--stored persist, slack-card.pr shows staging."""
    monkeypatch.setitem(changes.REPOS, "acme/app", changes.Repo("acme/app", {"approval": True}))
    monkeypatch.setattr(cli, "HOME", tmp_path)
    monkeypatch.setenv("CCU_RUN", "run-1")
    monkeypatch.setenv("CCU_DRIVE", "ask-1")
    monkeypatch.delenv("CCU_URL", raising=False)

    db_path, sock = tmp_path / "log.db", tmp_path / "ccu.sock"
    now = 1_700_000_000.0
    pr_id = "acme/app#42"
    staging_note = "Staging canary passed: 0 errors over 15m"
    stored_paths = ("migrations/001_init.sql", "cc_unichat/log.py")

    store0 = log.DriveLog(db_path)
    st0 = replace(
        State().put(
            Lane(id="lane-a", wait=None, channel="C1", asks=frozenset({"ask-1"})),
            Ask(id="ask-1", wait=OWNER, words="land PR #42", source="C1/1", lane="lane-a"),
            Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="implement PR #42"),
            Run(
                id="run-1",
                wait=OWNER,
                role="operator",
                about="task-1",
                lane="lane-a",
                host="local",
                started=now - 10.0,
            ),
        ),
        seq=5,
    )
    store0.db.execute("begin immediate")
    with store0.db:
        store0.persist("ask-1", State(), st0, {}, full=True)

    enqueued: list[tuple[str, str]] = []

    async def fake_read(_id: str, eff: Effect, _st: State) -> tuple[str, str, dict[str, Any]]:
        return (
            "change.read",
            eff.data["change"],
            {
                "asked": eff.data["head"],
                "head": H1,
                "base": "main",
                "branch": "feat/staging-proof",
                "title": "Add staging migration",
                "body": "## Summary\nAdds migration and verifies staging.\n",
                "state": "open",
                "files": list(stored_paths),
                "comments": [],
                "node": "PR_42",
                "home": "acme/app",
                "checks": {"ci": "success"},
            },
        )

    async def fake_enqueue(_id: str, eff: Effect, _st: State) -> None:
        enqueued.append((eff.data["change"], eff.data["head"]))

    execs = dict.fromkeys(effects.EXECUTORS, _noop) | {
        "change.read": fake_read,
        "change.grade": effects.EXECUTORS["change.grade"],
        "enqueue": fake_enqueue,
    }
    dr1 = Drives(store0, execs, now=lambda: now)
    server1 = None
    try:
        dr1.daemons["ask-1"].ready = True
        dr1.started()
        server1 = await dr1.listen(sock)

        res_hold = await asyncio.to_thread(
            CliRunner().invoke,
            cli.main,
            [
                "change",
                pr_id,
                "--head",
                H1,
                "--ready",
                "--hold",
                "waiting on DB backup",
                "--staging",
                staging_note,
                "--stored",
                stored_paths[0],
                "--stored",
                stored_paths[1],
            ],
        )
        assert res_hold.exit_code == 0, res_hold.output
        await _settle(dr1)

        ch1 = dr1.daemons["ask-1"].state[pr_id]
        assert isinstance(ch1, changes.Change)
        assert ch1.ready is False
        assert ch1.why == "waiting on DB backup"
        assert ch1.refused == "waiting on DB backup"
        assert ch1.staging == staging_note
        assert ch1.stored == stored_paths
        assert ch1.graded == H1 and ch1.verdict == "green"
        assert ch1.approval is None and ch1.queued is None and enqueued == []
    finally:
        await _stop_drives(dr1, server1)

    store2 = log.DriveLog(db_path)
    dr2 = Drives(store2, execs, now=lambda: now + 20.0)
    server2 = None
    try:
        dr2.daemons["ask-1"].ready = True
        dr2.started()
        server2 = await dr2.listen(sock)
        ch_reopened = dr2.daemons["ask-1"].state[pr_id]
        assert ch_reopened.staging == staging_note
        assert ch_reopened.stored == stored_paths
        assert ch_reopened.ready is False and ch_reopened.why == "waiting on DB backup"
        assert ch_reopened.approval is None

        res_ready = await asyncio.to_thread(
            CliRunner().invoke,
            cli.main,
            ["change", pr_id, "--head", H1, "--ready"],
        )
        assert res_ready.exit_code == 0, res_ready.output
        await _settle(dr2)

        st2 = dr2.daemons["ask-1"].state
        ch_ready = st2[pr_id]
        assert ch_ready.ready is True and ch_ready.why == ""
        assert ch_ready.staging == staging_note and ch_ready.stored == stored_paths
        assert ch_ready.approval == f"{pr_id}@{H1[:7]}"
        post = next(p for p in st2.of(Post) if p.about == ch_ready.approval)

        rendered_cards: list[dict[str, Any]] = []

        async def fake_cc_slack(*args: str) -> dict[str, Any]:
            assert args[:3] == ("card", "render", "--card")
            card_json = json.loads(Path(args[3]).read_text())
            rendered_cards.append(card_json)
            stg = card_json["prs"][0].get("staging", "")
            return {
                "blocks": [
                    {"type": "header", "text": {"type": "plain_text", "text": card_json["title"]}},
                    {"type": "section", "text": {"type": "mrkdwn", "text": f"*Staging:* {stg}"}},
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "action_id": f"cc-slack-card:wait:0:{card_json['waits']}",
                                "text": {"type": "plain_text", "text": changes.APPROVE},
                                "value": json.dumps({"label": changes.APPROVE}),
                            },
                            {
                                "type": "button",
                                "action_id": f"cc-slack-card:wait:1:{card_json['waits']}",
                                "text": {"type": "plain_text", "text": changes.HOLD},
                                "value": json.dumps({"label": changes.HOLD}),
                            },
                        ],
                    },
                ]
            }

        drawn = await slack.Slack(fake_cc_slack, picture.PICTURES).draw(post, st2)
        assert len(rendered_cards) == 1
        assert rendered_cards[0]["status"] == "needs_you"
        assert rendered_cards[0]["options"] == [changes.APPROVE, changes.HOLD]
        assert rendered_cards[0]["prs"][0]["staging"] == staging_note
        assert any(staging_note in json.dumps(blk) for blk in drawn.blocks)
    finally:
        await _stop_drives(dr2, server2)


@pytest.mark.anyio
async def test_route_event_owned_channel_two_lanes_owned_thread_paused_shared_dm_and_ambiguous_drive(
    tmp_path: Path,
) -> None:
    """route_event routes owned channels (incl. two lanes of one drive) and owned threads once; stores shared DM & ambiguous drives silently."""
    db_path, now = tmp_path / "owned-slack.db", 2_000.0
    dm_ask_ref = "https://slack.example/archives/D_DM/p1700000000000100"
    dm_post_ref = "https://slack.example/archives/D_DM/p1700000000000200"
    ambig_ask_ref = "https://slack.example/archives/C_AMBIG/p1700000000000300"

    st0 = log.DriveLog(db_path)
    try:
        # Drive A owns C_A via TWO lanes, owns a DM Ask thread & DM Post thread, plus one thread in C_AMBIG.
        st_a = State().put(
            Lane(id="lane-a1", wait=None, channel="C_A"),
            Lane(id="lane-a2", wait=None, channel="C_A"),
            Lane(id="lane-a-ambig", wait=None, channel="C_AMBIG"),
            Ask(id="ask-a", wait=OWNER, words="Alpha DM thread", source=dm_ask_ref, lane="lane-a1"),
            Ask(id="ask-a-ambig", wait=OWNER, words="Alpha ambig thread", source=ambig_ask_ref, lane="lane-a-ambig"),
            Post(id="post-a-dm", wait=None, about="ask-a", channel="D_DM", doc={"blocks": [{"kind": "text", "text": "Update"}]}, at=now, ref=dm_post_ref),
        )
        # Drive B owns C_B and ALSO has a lane on C_AMBIG (making top-level C_AMBIG ambiguous across drives).
        st_b = State().put(
            Lane(id="lane-b", wait=None, channel="C_B"),
            Lane(id="lane-b-ambig", wait=None, channel="C_AMBIG"),
            Ask(id="ask-b", wait=OWNER, words="Beta", source="https://slack.example/archives/C_B/p1", lane="lane-b"),
        )
        # Drive P is paused and owns C_P (with one already-heard frame).
        st_p = State().put(
            Lane(id="lane-p", wait=None, channel="C_P", paused="holding"),
            Ask(id="ask-p", wait=OWNER, words="Paused", source="https://slack.example/archives/C_P/p1", lane="lane-p"),
            intake.Heard(id="heard:fr-p-old", wait=None, kind="owner.said", at=now),
        )
        for did, st in (("ask-a", st_a), ("ask-b", st_b), ("ask-p", st_p)):
            if did == "ask-p":
                st_u = st.put(replace(st["lane-p"], paused=None))
                st0.of(did).persist(State(), st_u, {}, full=True)
                st_bud, _ = st0.of(did).append(st0.load(did), now, "budget.configured", spend.BUDGET, spend.DEFAULT | {"scoped": True})
                st0.of(did).persist(st_bud, st_bud.put(replace(st_bud["lane-p"], paused="holding")), {})
            else:
                st0.of(did).persist(State(), st, {}, full=True)
                st0.of(did).append(st0.load(did), now, "budget.configured", spend.BUDGET, spend.DEFAULT | {"scoped": True})
    finally:
        st0.db.close()

    def msg_ev(fid: str, ch: str, link: str, text: str, thread_ts: str = "") -> tuple[str, str, dict[str, Any]]:
        frame: dict[str, Any] = {"id": fid, "kind": "message", "user": "U1", "channel": ch, "link": link, "text": text}
        if thread_ts:
            frame["thread_ts"] = thread_ts
        ev = intake.event_of(frame, "U1")
        assert ev is not None
        return ev

    # Phase 1: fault_mailbox unset -> owned channel/thread route once, paused queues once, shared DM & ambiguous drive stored silent (returns False, zero outward Slack/starts).
    outward: list[tuple[str, str]] = []
    started: list[tuple[str, str]] = []
    judged: list[tuple[str, str]] = []
    watched: list[tuple[str, str, str]] = []

    async def rec_out(_id: str, eff: Effect, _st: State) -> None:
        outward.append((eff.kind, str(eff.data)))

    async def rec_start(_id: str, eff: Effect, _st: State) -> None:
        started.append((eff.data["role"], eff.data["lane"]))

    async def rec_judge(_id: str, eff: Effect, _st: State) -> None:
        judged.append((eff.data["question"], eff.data["about"]))

    base_execs = dict.fromkeys(effects.EXECUTORS, _noop) | {
        "publish": rec_out,
        "react": rec_out,
        "run.start": rec_start,
        "judge": rec_judge,
    }
    st1 = log.DriveLog(db_path)
    dr1 = Drives(st1, base_execs, now=lambda: now + 10.0, fault_mailbox="")
    try:
        for dm in dr1.daemons.values():
            dm.ready = True
        dr1.watchers.append(lambda dr_id, _b, _a, ev: watched.append((dr_id, ev.kind, ev.subject)))

        # 1a. Owned channel with TWO lanes of the same drive routes to ask-a ONCE; redelivery produces 0 events & 0 watcher calls.
        ev_two_lanes = msg_ev("fr-two-lanes", "C_A", "https://slack.example/archives/C_A/p10", "two lanes same drive")
        assert dr1.route_event(*ev_two_lanes) is True
        await _settle(dr1)
        evs_a_1 = st1.of("ask-a").events(after=0)
        assert len([e for e in evs_a_1 if e.kind == "owner.said"]) == 1
        assert [e for e in st1.of("ask-b").events(after=0) if e.kind == "owner.said"] == []
        watched.clear()
        assert dr1.route_event(*ev_two_lanes) is True
        await _settle(dr1)
        assert watched == [] and len(st1.of("ask-a").events(after=0)) == len(evs_a_1)

        # 1b. Owned DM Ask thread, DM Post thread, and owned thread inside ambiguous C_AMBIG all route to ask-a ONCE.
        for fid, ch, ts, link, txt in (
            ("fr-dm-ask-th", "D_DM", "1700000000.000100", "https://slack.example/archives/D_DM/p1700000000000101?thread_ts=1700000000.000100", "reply dm ask"),
            ("fr-dm-post-th", "D_DM", "1700000000.000200", "https://slack.example/archives/D_DM/p1700000000000201?thread_ts=1700000000.000200", "reply dm post"),
            ("fr-ambig-th", "C_AMBIG", "1700000000.000300", "https://slack.example/archives/C_AMBIG/p1700000000000301?thread_ts=1700000000.000300", "reply ambig thread"),
        ):
            ev_th = msg_ev(fid, ch, link, txt, thread_ts=ts)
            assert dr1.route_event(*ev_th) is True
            await _settle(dr1)
            n_after = len(st1.of("ask-a").events(after=0))
            watched.clear()
            assert dr1.route_event(*ev_th) is True
            await _settle(dr1)
            assert watched == [] and len(st1.of("ask-a").events(after=0)) == n_after
        assert [e for e in st1.of("ask-b").events(after=0) if e.kind == "owner.said"] == []

        # 1c. Paused drive: already-heard frame skipped, new frame queued once with zero starts/outward Slack.
        outward.clear()
        started.clear()
        judged.clear()
        assert dr1.route_event(*msg_ev("fr-p-old", "C_P", "https://slack.example/archives/C_P/p9", "old paused")) is True
        ev_p_new = msg_ev("fr-p-new", "C_P", "https://slack.example/archives/C_P/p10", "new paused")
        assert dr1.route_event(*ev_p_new) is True and dr1.route_event(*ev_p_new) is True
        assert dr1.daemons["ask-p"].log.queued(limit=10) == []
        assert [r[0] for r in st1.db.execute("select frame from inbox where drive = 'ask-p' order by id")] == ["fr-p-new"]
        assert outward == [] and started == [] and judged == []

        # 1d. Shared DM (top-level, no owned thread) & ambiguous drive (top-level C_AMBIG): stored silent in unclaimed, zero drive events/replies/reactions/starts/judge.
        evs_before = {d: len(st1.of(d).events(after=0)) for d in ("ask-a", "ask-b", "ask-p")}
        watched.clear()
        ev_shared_dm = msg_ev("fr-shared-dm", "D_DM", "https://slack.example/archives/D_DM/p1700000000000900", "hello shared dm")
        ev_ambig_top = msg_ev("fr-ambig-top", "C_AMBIG", "https://slack.example/archives/C_AMBIG/p1700000000000901", "ambiguous top")
        assert dr1.route_event(*ev_shared_dm) is False
        assert dr1.route_event(*ev_ambig_top) is False
        await _settle(dr1)
        assert outward == [] and started == [] and judged == [] and watched == []
        assert {d: len(st1.of(d).events(after=0)) for d in ("ask-a", "ask-b", "ask-p")} == evs_before
        assert sorted(st1.db.execute("select frame, sent from unclaimed").fetchall()) == [
            ("fr-ambig-top", 0),
            ("fr-shared-dm", 0),
        ]
    finally:
        await _stop_drives(dr1)

    # Phase 2: restart with fault_mailbox configured -> internal operator.tell delivers unclaimed frames once, ZERO outward Slack/starts.
    fault_tells: list[dict[str, Any]] = []

    async def rec_tell(_id: str, eff: Effect, _st: State) -> None:
        fault_tells.append(dict(eff.data))

    outward.clear()
    started.clear()
    judged.clear()
    st2 = log.DriveLog(db_path)
    dr2 = Drives(st2, base_execs | {"operator.tell": rec_tell}, now=lambda: now + 20.0, fault_mailbox="ops@ccu-faults")
    try:
        for dm in dr2.daemons.values():
            dm.ready = True
        dr2.resume()
        await _settle(dr2)
        # Redelivering shared DM & ambiguous top-level now returns True (internal fault handling) with zero outward Slack/starts.
        assert dr2.route_event(*ev_shared_dm) is True
        assert dr2.route_event(*ev_ambig_top) is True
        await _settle(dr2)
        assert sorted(t["frame"] for t in fault_tells) == ["fr-ambig-top", "fr-shared-dm"]
        assert all(t["operator"] == "ops@ccu-faults" for t in fault_tells)
        assert sorted(st2.db.execute("select frame, sent from unclaimed").fetchall()) == [
            ("fr-ambig-top", 1),
            ("fr-shared-dm", 1),
        ]
        assert outward == [] and started == [] and judged == []
    finally:
        await _stop_drives(dr2)
