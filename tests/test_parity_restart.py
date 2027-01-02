"""Focused parity & restart proofs for Slack taps, missed schedules, merged config, stop-lane, and change cards."""

from __future__ import annotations

import asyncio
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

from cc_unichat import changes, config, effects, intake, log, picture, reduce, slack, spend, web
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
    tasks = [t for t in dr.tasks if not t.done()]
    for dm in dr.daemons.values():
        if dm.timer is not None:
            dm.timer.cancel()
        for t in list(dm.running):
            t.cancel()
            tasks.append(t)
    for t in list(dr.tasks):
        t.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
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
            store.of(dr_id).persist(State(), st, {}, full=True)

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
    """schedule.missed: overdue publish lease & Undo fire once in order without manual drain; late Undo refused."""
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
    store0.db.execute("begin immediate")
    with store0.db:
        store0.of("ask-1").persist(State(), st0, {}, full=True)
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
    finally:
        await _stop_drives(dr, server)


@pytest.mark.anyio
async def test_github_context_bad_merged_config_keeps_old_one_operator_mail_across_restart_fixed_restarts_once(
    tmp_path: Path, layers: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """github.context: bad merged config keeps old config, sends 1 operator mail across restart, fixed restarts once."""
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
    db_path = tmp_path / "drives.db"
    now = 1_700_000_000.0
    store0 = log.DriveLog(db_path)
    st0 = replace(
        State().put(
            Lane(id="lane-cfg", wait=None, channel="Ccfg", asks=frozenset({"ask-cfg"})),
            Ask(
                id="ask-cfg",
                wait=OWNER,
                words="config drive",
                source="Ccfg/1",
                lane="lane-cfg",
                mail="ccu-ask-cfg",
                operator="operator",
            ),
            spend.Budget(
                id=spend.BUDGET,
                wait=None,
                ceilings={"0": 400.0, "1": 200.0, "2": 100.0},
                meta=0.0,
                zone="UTC",
                scoped=True,
            ),
        ),
        seq=5,
    )
    store0.db.execute("begin immediate")
    with store0.db:
        store0.of("ask-cfg").persist(State(), st0, {}, full=True)
    store0.db.close()

    (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "Not/A_Real_Zone"\n')
    git(source, "commit", "-qam", "broken config")
    broken_sha = subprocess.check_output(["git", "log", "-1", "--format=%h"], cwd=source, text=True).strip()

    store1 = log.DriveLog(db_path)
    dr1 = Drives(store1, execs, now=lambda: now)
    try:
        dr1.daemons["ask-cfg"].ready = True
        dr1.started()
        dr1.resume()
        dr1.daemons["ask-cfg"].submit("config.merged", "acme/app", {"base": "main"})
        await _settle(dr1)
        assert killed == []
        assert dr1.daemons["ask-cfg"].state[spend.BUDGET].zone == "UTC"
        assert len(tells) == 1 and tells[0]["kind"] == "problem"
        probs = [e for e in store1.of("ask-cfg").events(after=0) if e.kind == "problem"]
        assert len(probs) == 1
        want_msg = f"ccu kept the config it loaded: .claude/unichat/config.toml at {broken_sha} fails startup"
        assert want_msg in probs[0].data["words"]
    finally:
        await _stop_drives(dr1)

    (source / ".claude/unichat/voice/gold.md").write_text("# Updated gold\n")
    git(source, "commit", "-qam", "non-config change")

    store2 = log.DriveLog(db_path)
    dr2 = Drives(store2, execs, now=lambda: now + 30.0)
    try:
        dr2.daemons["ask-cfg"].ready = True
        dr2.started()
        dr2.resume()
        await _settle(dr2)
        dr2.daemons["ask-cfg"].submit("config.merged", "acme/app", {"base": "main"})
        await _settle(dr2)
        assert len(tells) == 1
        assert killed == []
        assert dr2.daemons["ask-cfg"].state[spend.BUDGET].zone == "UTC"

        (source / ".claude/unichat/config.toml").write_text('[budget]\nzone = "UTC"\n')
        git(source, "commit", "-qam", "fixed config")
        dr2.daemons["ask-cfg"].submit("config.merged", "acme/app", {"base": "main"})
        await _settle(dr2)
        await asyncio.sleep(0)
        assert killed == [(os.getpid(), signal.SIGTERM)]
        dr2.daemons["ask-cfg"].submit("config.merged", "acme/app", {"base": "main"})
        await _settle(dr2)
        await asyncio.sleep(0)
        assert killed == [(os.getpid(), signal.SIGTERM)]
        assert len(tells) == 1
    finally:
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
        store.of("ask-a").persist(State(), st_a, {}, full=True)
        store.of("ask-b").persist(State(), st_b, {}, full=True)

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
        store0.of("ask-1").persist(State(), st0, {}, full=True)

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


@pytest.mark.anyio
async def test_open_start_bounded_decode_and_restart_parity_with_large_closed_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Startup decodes O(open+today+deps) independent of closed history and preserves reads, reopen, spend, recovery, deadlines, indexes and projections."""
    from cc_unichat import clock as clk
    from cc_unichat import pages, run as runner
    from cc_unichat.model import Ruling

    now = 1_700_050_000.0
    old_day = now - 5 * 86400.0
    execs = dict.fromkeys(effects.EXECUTORS, _noop)

    def seed(db_path: Path, n_closed: int) -> None:
        st0 = log.DriveLog(db_path)
        opt_doc = {"title": "Pick", "blocks": [{"kind": "options", "options": [{"label": "Go"}, {"label": "Stop"}]}]}
        ref_doc = {"title": "Ref", "blocks": [{"kind": "text", "text": "See {dec-undo|Pick}"}]}
        closed_tx = tmp_path / f"tx-{n_closed}.jsonl"
        closed_tx.write_text(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": "closed ok"}]}}) + "\n")
        subs: list[Any] = [
            spend.Budget(id=spend.BUDGET, wait=Wait(deadline=now + 3600.0), ceilings={"0": 500.0, "1": 500.0, "2": 100.0}, meta=0.1, zone="UTC", scoped=True),
            Lane(id="lane-a", wait=OWNER, channel="Ca", asks=frozenset({"ask-1"}), session="sess-cur", driver="pi"),
            Ask(id="ask-1", wait=OWNER, words="Main drive", source="https://slack.example/archives/Ca/p1", lane="lane-a", mail="ccu-ask-1"),
            # Closed history scaling with n_closed (none should be decoded on startup)
            *(Ask(id=f"ask-h-{i}", wait=None, words=f"Old ask {i}", source=f"https://slack.example/archives/Ca/p{100 + i}", lane="lane-a") for i in range(n_closed)),
            *(Task(id=f"task-h-{i}", wait=None, ask=f"ask-h-{i}", lane="lane-a", brief=f"Old task {i}", outcome="ok") for i in range(n_closed)),
            *(Run(id=f"run-h-{i}", wait=None, role="builder", about=f"task-h-{i}", lane="lane-a", outcome="ok", dollars=9.0, started=old_day - 10, finished=old_day, stream=str(closed_tx) if i == 0 else None) for i in range(n_closed)),
            *(Decision(id=f"dec-h-{i}", wait=None, ask=f"ask-h-{i}", lane="lane-a", doc=opt_doc, answer="Go", answered_at=old_day, answer_seq=i + 1) for i in range(n_closed)),
            *(Undo(id=f"undo-dec-h-{i}", wait=None, decision=f"dec-h-{i}") for i in range(n_closed)),
            *(Post(id=f"post-h-{i}", wait=None, about=f"ask-h-{i}", channel="Ca", doc={"blocks": [{"kind": "text", "text": f"old {i}"}]}, ref=f"https://slack.example/archives/Ca/p{5000 + i}", at=old_day) for i in range(n_closed)),
            *(pages.Page(id=f"page-h-{i}", wait=None, about=f"ask-h-{i}", lane="lane-a", title=f"Page {i}", at=old_day) for i in range(n_closed)),
            *(changes.Change(id=f"acme/r#{i + 10}", wait=None, repo="acme/r", number=i + 10, ask=f"ask-h-{i}", lane="lane-a", head=H1, active=old_day, status="merged") for i in range(n_closed)),
            # Closed ask-scoped ruling (must NOT leak into ruling_global!)
            Ruling(id="ruling-1", wait=None, words="Scoped only", scope="ask-h-0", at=old_day),
            # Resident owner runs: one old session, one current session (for owner_last + run_session cumulative dedup)
            Run(id="run-own-old", wait=None, role="owner", about="lane-a", lane="lane-a", outcome="ok", dollars=4.0, session="sess-old", started=old_day - 5, finished=old_day),
            Run(id="run-own-cur", wait=None, role="owner", about="lane-a", lane="lane-a", outcome="ok", dollars=5.0, session="sess-cur", started=old_day + 100, finished=old_day + 110, usage="cumulative"),
            # Today's closed run (must be counted in today's spend)
            Run(id="run-today", wait=None, role="builder", about="task-dep", lane="lane-a", outcome="ok", dollars=12.5, started=now - 60, finished=now - 30, result="Closed dep completed cleanly"),
            # Closed dependency task + open task depending on it + live run + open deadline task
            Task(id="task-dep", wait=None, ask="ask-1", lane="lane-a", brief="Dep task", outcome="ok"),
            Task(id="task-open", wait=Wait(until=frozenset({"run-open"})), ask="ask-1", lane="lane-a", brief="Open work", after=("task-dep",)),
            Run(id="run-open", wait=Wait(deadline=now + 300.0), role="builder", about="task-open", lane="lane-a", started=now - 10, stream=str(closed_tx)),
            Run(id="run-own-live", wait=Wait(deadline=now + 300.0), role="owner", about="lane-a", lane="lane-a", session="sess-cur", started=now - 5),
            Task(id="task-due", wait=Wait(deadline=now + 20.0), ask="ask-1", lane="lane-a", brief="Due soon"),
            # Closed decision with open Undo + closed dependent task (must reopen on undo!) + closed referencing post
            Decision(id="dec-undo", wait=None, ask="ask-1", lane="lane-a", doc=opt_doc, answer="Go", answered_at=now - 20.0, answer_seq=20),
            Undo(id="undo-dec-undo", wait=Wait(deadline=now + 200.0), decision="dec-undo"),
            Post(id="post-dec-undo", wait=None, about="dec-undo", channel="Ca", doc=opt_doc, ref="https://slack.example/archives/Ca/p9001", at=now - 40.0),
            Task(id="task-after-undo", wait=None, ask="ask-1", lane="lane-a", brief="After undo", outcome="ok", after=("dec-undo",)),
            Post(id="post-ref-undo", wait=None, about="ask-h-1", channel="Ca", doc=ref_doc, ref="https://slack.example/archives/Ca/p9002", at=old_day),
            # Stale answered decision missing Undo (must be recovered by daemon.started)
            Decision(id="dec-stale", wait=None, ask="ask-1", lane="lane-a", doc=opt_doc, answer="Go", answered_at=old_day, answer_seq=21),
            Post(id="post-dec-stale", wait=None, about="dec-stale", channel="Ca", doc=opt_doc, ref="https://slack.example/archives/Ca/p9003", at=old_day),
        ]
        st = replace(State().put(*subs), seq=500)
        with st0._tx():
            st0.of("ask-1").persist(State(), st, {}, full=True)
        st0.db.close()

    async def count_boot(db_path: Path) -> tuple[int, int]:
        real_decode = log.decode
        decoded: list[str] = []

        def spy(cls: type, data: str, known: Any, moved: Any = (), id: str = "") -> Any:
            if id:
                decoded.append(id)
            return real_decode(cls, data, known, moved, id)

        monkeypatch.setattr(log, "decode", spy)
        st = log.DriveLog(db_path)
        dr = Drives(st, execs, now=lambda: now)
        try:
            boot_n = len(decoded)
            dr.started()
            dr.daemons["ask-1"].submit("say", "ask-1", {"doc": {"blocks": [{"kind": "text", "text": "ping"}]}})
            after_write_n = len(decoded)
            return boot_n, after_write_n - boot_n
        finally:
            await _stop_drives(dr)

    small_db, large_db = tmp_path / "small.db", tmp_path / "large.db"
    seed(small_db, 20)
    seed(large_db, 250)
    boot_small, write_small = await count_boot(small_db)
    boot_large, write_large = await count_boot(large_db)
    assert boot_large == boot_small and boot_large < 60
    assert write_small == 0 and write_large == 0

    # Restart parity checks on the large-history DB
    st_full = log.DriveLog(large_db, readonly=True)
    full_state = st_full.load("ask-1")
    st_full.db.close()

    st = log.DriveLog(large_db)
    dr = Drives(st, execs, now=lambda: now)
    try:
        dm = dr.daemons["ask-1"]
        # Indexes & projections match full state
        assert not dm.state.linked("ruling_global", "")
        assert list(dm.state.linked("owner_last", "lane-a")) == ["run-own-cur"]
        assert runner.projection(dm.state, "task-open") == runner.projection(full_state, "task-open")
        assert clk.deadlines(dm.state) == clk.deadlines(full_state)
        assert sum(r.dollars for r in spend.spent(dm.state, now, "UTC")) == 12.5

        # Reads: closed records, list, spend, closed transcript, workers
        assert dr.answer({"drive": "ask-1", "kind": "show", "subject": "run-h-0"})["id"] == "run-h-0"
        listed = dr.answer({"drive": "ask-1", "kind": "show", "subject": "lane-a", "data": {"list": True}})
        assert listed["ask-h-0"] == "Ask closed" and listed["task-h-249"] == "Task closed"
        assert dr.answer({"drive": "ask-1", "kind": "spend", "subject": ""})["dollars"] == 12.5
        tx = dr.answer({"drive": "ask-1", "kind": "transcript", "subject": "run-h-0"})
        assert tx.get("unknown") is None and tx["lines"]
        workers = dr.answer({"drive": "ask-1", "kind": "workers", "subject": ""})
        assert "run-own-old" in workers["coordinator"]["runs"] and "run-own-cur" in workers["coordinator"]["runs"]

        # Recovery: daemon.started checks live run and creates missing Undo for dec-stale
        dr.started()
        assert "undo-dec-stale" in dm.state.subjects and not dm.state["undo-dec-stale"].open
        assert any(e.kind == "run.check" and e.data["run"] == "run-open" for _, e in dm.log.pending())

        # Cumulative session billing across restart deducts run-own-cur ($5.0) from $18.0 -> $13.0
        dm.submit("run.ended", "run-own-live", {"outcome": "ok", "dollars": 18.0, "session": "sess-cur"})
        assert dm.state["run-own-live"].dollars == pytest.approx(13.0)

        # Reopen via decision.undone reopens closed dependent task-after-undo and redraws closed post-ref-undo
        dm.submit("decision.undone", "dec-undo", {})
        assert dm.state["dec-undo"].open and dm.state["task-after-undo"].open
        assert any(e.kind == "publish" and e.data["post"] == "post-ref-undo" for _, e in dm.log.pending())

        # Reopen/edit closed historical ask via owner.edited routed through Drives
        assert dr.route_event("owner.edited", "https://slack.example/archives/Ca/p100", {"channel": "Ca", "frame": "fr-ed-0", "text": "Edited old ask"}) is True
        assert dm.state["ask-h-0"].words == "Edited old ask"

        # Deadline fires after restart
        dr.now = dm.now = lambda: now + 25.0
        dm.drain()
        assert not dm.state["task-due"].open and dm.state["task-due"].outcome == "due"
    finally:
        await _stop_drives(dr)
