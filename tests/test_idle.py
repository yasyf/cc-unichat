from __future__ import annotations

import json
import os
import sys
from collections import Counter
from pathlib import Path

import pytest

from cc_unichat import changes, context, hosts, meta, pages, reduce, spend
from cc_unichat.changes import Approval, Change, PastQueue, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Decision, Effect, Event, Lane, Post, Record, Run, State, Task, Wait, until
from cc_unichat.pages import IDLE_GRACE, Idle, ask_activity, idle_entries, idle_text, wake_idle, watch_idle
from cc_unichat.spend import BUDGET, DEFAULT
from tests.cases import QUESTION
from tests.test_reduce import SAID, Story
from tests.test_run import judge, publish, react, settle, title


def open_deliverable_story(
    *, deliverable: str = "Resolve all 78 decision rows", with_context: bool = True
) -> tuple[Story, str, str]:
    story = Story()
    story("budget.configured", BUDGET, **DEFAULT)
    cfg = {"channel": "C1", "context": "o/docs:context/proj"} if with_context else {"channel": "C1"}
    story("lane.configured", "lane-proj", **cfg)
    story("lane.asked", "lane-proj", text="Work through project decisions", deliverable=deliverable)
    ask_id = f"ask-{story.state.seq}"
    run_id = story.state["lane-proj"].run
    assert run_id is not None
    return story, ask_id, run_id


def test_incident_shape_one_open_decision_and_77_remaining_question_records_signals_operator_only() -> None:
    story, ask_id, run_id = open_deliverable_story()
    story("decide", ask_id, doc=QUESTION)
    dec_id = f"dec-{story.state.seq}"
    records = [
        Record(
            id="proj/QN01",
            wait=None,
            kind="question",
            path="context/proj/questions/QN01.md",
            title="Already decided",
            status="ruled",
            lane="lane-proj",
            commit="c1",
        ),
        *(
            Record(
                id=f"proj/QN{i:02d}",
                wait=None,
                kind="question",
                path=f"context/proj/questions/QN{i:02d}.md",
                title=f"Decision row {i}",
                status="open",
                lane="lane-proj",
                commit="c1",
            )
            for i in range(2, 79)
        ),
    ]
    story.state = story.state.put(*records)

    # While coordinator run is active, ask is active and no Idle timer is armed.
    assert ask_activity(story.state, story.state[ask_id], story.at)[0] == "active"
    assert f"idle-{ask_id}" not in story.state.subjects

    # Coordinator turn ends leaving 1 open card and 77 open question records with no active/queued work.
    story.at = 100.0
    ended_effs = story("run.ended", run_id, outcome="ok")
    assert not any(e.kind == "operator.tell" for e in ended_effs)
    idle_sub = story.state[f"idle-{ask_id}"]
    assert isinstance(idle_sub, Idle) and idle_sub.open and idle_sub.wait == Wait(deadline=100.0 + IDLE_GRACE)

    st, rem, waits = ask_activity(story.state, story.state[ask_id], 100.0)
    assert st == "idle"
    assert rem == [f"1 open decision ({dec_id})", "77 open question records"]
    assert waits == [f"decision: {dec_id} ({QUESTION['title']})"]

    live_out = spend.live(story.state, 100.0)
    assert "Idle asks (1):" in live_out
    assert ask_id in live_out and "Resolve all 78 decision rows" in live_out
    assert "77 open question records" in live_out and f"decision: {dec_id}" in live_out
    assert "unblocked" not in live_out.lower()

    # Firing the grace deadline emits only operator.tell (no owner post, no auto-launched run).
    story.at = 100.0 + IDLE_GRACE
    fired = story("deadline.fired", f"idle-{ask_id}", deadline=story.at)
    assert [e.kind for e in fired] == ["operator.tell"]
    told = fired[0].data
    assert told["about"] == ask_id and told["lane"] == "lane-proj" and "to" not in told
    assert f"Idle ask {ask_id} (lane-proj): no active or queued work." in told["text"]
    assert "Deliverable: Resolve all 78 decision rows" in told["text"]
    assert f"Remaining: 1 open decision ({dec_id}), 77 open question records" in told["text"]
    assert f"Waits: decision: {dec_id} ({QUESTION['title']})" in told["text"]
    assert "unblocked" not in told["text"].lower()
    assert story.state[f"idle-{ask_id}"] == Idle(
        id=f"idle-{ask_id}", wait=None, target=ask_id, lane="lane-proj", reported=True
    )

    # Also works when deliverable text is not explicitly set, using open context records on the lane.
    no_text, ask2, run2 = open_deliverable_story(deliverable="", with_context=True)
    no_text.state = no_text.state.put(*records)
    no_text.at = 200.0
    no_text("run.ended", run2, outcome="ok")
    assert no_text.state[f"idle-{ask2}"].wait == Wait(deadline=200.0 + IDLE_GRACE)
    no_text.at = 200.0 + IDLE_GRACE
    [eff2] = no_text("deadline.fired", f"idle-{ask2}", deadline=no_text.at)
    assert eff2.kind == "operator.tell" and "77 open question records" in eff2.data["text"]
    assert "Waits: none recorded" in eff2.data["text"]


def test_actual_waits_cover_decision_scheduled_check_external_dependency_and_none_recorded() -> None:
    # 1. Legitimate single owner decision wait: reported neutrally, never labeled unblocked.
    s_dec, ask_d, run_d = open_deliverable_story(deliverable="Pick release day", with_context=False)
    s_dec("decide", ask_d, doc=QUESTION)
    dec_id = f"dec-{s_dec.state.seq}"
    s_dec.at = 10.0
    s_dec("run.ended", run_d, outcome="ok")
    s_dec.at = 10.0 + IDLE_GRACE
    [eff_d] = s_dec("deadline.fired", f"idle-{ask_d}", deadline=s_dec.at)
    assert f"Waits: decision: {dec_id} ({QUESTION['title']})" in eff_d.data["text"]
    assert "unblocked" not in eff_d.data["text"].lower()

    # 2. Scheduled check (--at beyond grace).
    s_chk, ask_c, run_c = open_deliverable_story(deliverable="Verify canary", with_context=False)
    s_chk.at = 100.0
    s_chk("task", ask_c, brief="Check canary metrics", at=100.0 + 3600.0)
    task_c = f"task-{s_chk.state.seq}"
    s_chk("run.ended", run_c, outcome="ok")
    st_c, rem_c, waits_c = ask_activity(s_chk.state, s_chk.state[ask_c], 100.0)
    assert st_c == "idle" and rem_c == [f"1 open task ({task_c})"]
    assert waits_c[0].startswith(f"scheduled check: {task_c} (looks again ")
    s_chk.at = 100.0 + IDLE_GRACE
    [eff_c] = s_chk("deadline.fired", f"idle-{ask_c}", deadline=s_chk.at)
    assert f"Waits: scheduled check: {task_c}" in eff_c.data["text"]

    # 3a. External dependency: open PR waiting on external CI / review (no approval card).
    s_pr, ask_p, run_p = open_deliverable_story(deliverable="Land PR", with_context=False)
    pr = Change(
        id="o/r#7",
        wait=Wait(deadline=5000.0),
        repo="o/r",
        number=7,
        ask=ask_p,
        lane="lane-proj",
        head="abc1234",
        active=10.0,
        title="Add endpoint",
        verdict="pending",
    )
    s_pr.state = s_pr.state.put(pr)
    s_pr.at = 20.0
    s_pr("run.ended", run_p, outcome="ok")
    assert ask_activity(s_pr.state, s_pr.state[ask_p], 20.0) == (
        "idle",
        ["1 open PR (o/r#7)"],
        ["external dependency: o/r#7 (PR pending)"],
    )

    # 3b. Open PR with open Approval card reports as decision (not duplicated as external dependency).
    app = Approval(id="o/r#7@abc1234", wait=OWNER, ask=ask_p, lane="lane-proj", change="o/r#7", doc=QUESTION)
    pr_with_app = Change(
        id="o/r#7",
        wait=until("o/r#7@abc1234"),
        repo="o/r",
        number=7,
        ask=ask_p,
        lane="lane-proj",
        head="abc1234",
        active=10.0,
        title="Add endpoint",
        approval="o/r#7@abc1234",
    )
    s_pr.state = s_pr.state.put(pr_with_app, app)
    st_app, rem_app, waits_app = ask_activity(s_pr.state, s_pr.state[ask_p], 20.0)
    assert st_app == "idle" and rem_app == ["1 open PR (o/r#7)"]
    assert waits_app == ["decision: o/r#7@abc1234 (Add endpoint)"]

    # 3c. External dependency: child task waiting on parent lane.
    parent_state = State().put(
        Lane(id="lane-up", wait=OWNER, channel="C1"),
        Lane(id="lane-child", wait=OWNER, channel="C1", parent="lane-up"),
        Ask(
            id="ask-child",
            wait=until("task-p"),
            words="Subwork",
            source="ask-child",
            lane="lane-child",
            deliverable="Done",
        ),
        Task(
            id="task-p", wait=until("lane-up"), ask="ask-child", lane="lane-child", brief="Need ruling", role="parent"
        ),
    )
    assert ask_activity(parent_state, parent_state["ask-child"], 0.0) == (
        "idle",
        ["none recorded"],
        ["external dependency: task-p (waiting on lane-up)"],
    )

    # 4. None recorded: open ask with unmet deliverable and no recorded wait.
    s_none, ask_n, run_n = open_deliverable_story(deliverable="Ship report", with_context=False)
    s_none.at = 50.0
    s_none("run.ended", run_n, outcome="ok")
    assert ask_activity(s_none.state, s_none.state[ask_n], 50.0) == ("idle", ["none recorded"], ["none recorded"])
    s_none.at = 50.0 + IDLE_GRACE
    [eff_n] = s_none("deadline.fired", f"idle-{ask_n}", deadline=s_none.at)
    assert "Remaining: none recorded" in eff_n.data["text"] and "Waits: none recorded" in eff_n.data["text"]


def test_distinguishes_active_queued_and_idle_including_caps_spend_and_sibling_asks() -> None:
    # Active: unheld task run.
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship feature", with_context=False)
    story("task", ask_id, brief="Build feature", role="builder")
    task_id = f"task-{story.state.seq}"
    story("run.ended", run_id, outcome="ok")
    assert ask_activity(story.state, story.state[ask_id], story.at)[0] == "active"
    assert f"idle-{ask_id}" not in story.state.subjects

    # Queued: task waiting behind host cap (no live run for task-q).
    capped = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-q"), words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Task(id="task-q", wait=OWNER, ask="ask-1", lane="lane-a", brief="Queued work", role="builder"),
    )
    assert ask_activity(capped, capped["ask-1"], 0.0)[0] == "queued"

    # Queued: run held on spend ceiling.
    held_spend = State().put(
        Lane(id="lane-a", wait=until("run-h"), channel="C1", run="run-h"),
        Ask(id="ask-1", wait=until("run-h"), words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Run(
            id="run-h",
            wait=until(BUDGET),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-1"}),
            held={"run": "run-h"},
        ),
    )
    assert ask_activity(held_spend, held_spend["ask-1"], 0.0)[0] == "queued"

    # Queued: pending lane wake for this ask.
    pending_wake = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1", pending=(9,), asks=frozenset({"ask-1"})),
        Ask(id="ask-1", wait=OWNER, words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
    )
    assert ask_activity(pending_wake, pending_wake["ask-1"], 0.0)[0] == "queued"

    # Active: lane-wide coordinator turn (asks empty, e.g. operator steer via cci.record).
    steered = State().put(
        Lane(id="lane-a", wait=until("run-s"), channel="C1", run="run-s"),
        Ask(id="ask-1", wait=OWNER, words="Build", source="ask-1", lane="lane-a", deliverable="Ship"),
        Run(id="run-s", wait=Wait(deadline=600.0), role="owner", about="lane-a", lane="lane-a"),
    )
    assert ask_activity(steered, steered["ask-1"], 0.0)[0] == "active"

    # Active: child ask has an active run -> parent ask is active.
    with_child = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-p", wait=until("ask-c"), words="Parent", source="ask-p", lane="lane-a", deliverable="Ship"),
        Ask(id="ask-c", wait=until("task-c"), words="Child", source="ask-c", lane="lane-a", parent="ask-p"),
        Task(id="task-c", wait=until("run-c"), ask="ask-c", lane="lane-a", brief="Run", role="builder"),
        Run(id="run-c", wait=Wait(deadline=600.0), role="builder", about="task-c", lane="lane-a"),
    )
    assert ask_activity(with_child, with_child["ask-p"], 0.0)[0] == "active"

    # Idle: coordinator turn on the same lane explicitly for a DIFFERENT ask does not hide idle.
    sibling_busy = State().put(
        Lane(id="lane-a", wait=until("run-other"), channel="C1", run="run-other"),
        Ask(id="ask-1", wait=OWNER, words="Idle one", source="ask-1", lane="lane-a", deliverable="Ship 1"),
        Ask(id="ask-2", wait=until("run-other"), words="Active one", source="ask-2", lane="lane-a"),
        Run(
            id="run-other",
            wait=Wait(deadline=600.0),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-2"}),
        ),
    )
    assert ask_activity(sibling_busy, sibling_busy["ask-1"], 0.0)[0] == "idle"
    assert task_id in story.state.subjects


def test_avoids_transient_noise_between_turns_and_short_checkbacks() -> None:
    # Work queued before IDLE_GRACE drops the armed Idle timer.
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship", with_context=False)
    story.at = 100.0
    story("run.ended", run_id, outcome="ok")
    deadline = story.state[f"idle-{ask_id}"].wait.deadline
    assert deadline == 100.0 + IDLE_GRACE

    story.at = 130.0
    story("task", ask_id, brief="Start next step", role="builder")
    assert f"idle-{ask_id}" not in story.state.subjects

    # Short scheduled check-back fires before IDLE_GRACE and wakes lane cleanly without operator alert.
    short_s, ask_s, run_s = open_deliverable_story(deliverable="Poll once", with_context=False)
    short_s.at = 200.0
    short_s("task", ask_s, brief="Quick check", at=260.0)
    chk_id = f"task-{short_s.state.seq}"
    short_s("run.ended", run_s, outcome="ok")
    assert short_s.state[f"idle-{ask_s}"].wait == Wait(deadline=200.0 + IDLE_GRACE)
    short_s.at = 260.0
    woke = short_s("deadline.fired", chk_id, deadline=260.0)
    assert any(e.kind == "run.start" for e in woke) and not any(e.kind == "operator.tell" for e in woke)
    assert f"idle-{ask_s}" not in short_s.state.subjects


@pytest.mark.anyio
async def test_operator_delivery_dedupes_across_restarts_and_signals_again_on_new_idle_episode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    posts_log = tmp_path / "cci_posts.log"
    fake_cci = tmp_path / "cci"
    fake_cci.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, sys\n"
        f"p = pathlib.Path({str(posts_log)!r})\n"
        "rec = {'argv': sys.argv[1:], 'text': sys.stdin.read()}\n"
        "with p.open('a') as f:\n"
        "    f.write(json.dumps(rec) + '\\n')\n"
        "print('#99')\n"
    )
    fake_cci.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")

    now = [1000.0]

    async def stub_start(id: str, effect: Effect, st: State) -> Outcome:
        return "run.started", effect.data["run"], {"host": "local", "stream": "/s/stub.jsonl", "pid": 1}

    async def stub_check(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_follow(id: str, effect: Effect, st: State) -> Outcome:
        return "run.alive", effect.data["run"], {"progress": "ok"}

    async def stub_ctx_read(id: str, effect: Effect, st: State) -> Outcome:
        recs = [
            {
                "id": f"proj/QN{i:02d}",
                "project": "proj",
                "kind": "question",
                "path": f"context/proj/questions/QN{i:02d}.md",
                "title": f"Row {i}",
                "status": "ruled" if i == 1 else "open",
                "cites": [],
                "lane": "lane-proj",
            }
            for i in range(1, 79)
        ]
        return "context.indexed", "o/docs", {**effect.data, "commit": "c1", "records": recs, "removed": []}

    execs = {
        **EXECUTORS,
        "operator.tell": meta.tell,
        "context.read": stub_ctx_read,
        "run.start": stub_start,
        "run.check": stub_check,
        "run.follow": stub_follow,
        "judge": judge,
        "react": react,
        "publish": publish,
        "title": title,
    }

    db_path = tmp_path / "log.db"
    d1 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d1.submit("budget.configured", BUDGET, DEFAULT)
    d1.submit("lane.configured", "lane-proj", {"channel": "C1", "context": "o/docs:context/proj"})
    d1.submit("lane.asked", "lane-proj", {"text": "Finish rows", "deliverable": "Resolve 78 decision rows"})
    ask_id = f"ask-{d1.state.seq}"
    run1 = d1.state["lane-proj"].run
    assert run1 is not None
    d1.submit("decide", ask_id, {"doc": QUESTION})
    dec_id = f"dec-{d1.state.seq}"
    await settle(d1)

    # End coordinator run -> Idle armed at 1000 + IDLE_GRACE.
    d1.submit("run.ended", run1, {"outcome": "ok"})
    await settle(d1)
    assert isinstance(d1.state[f"idle-{ask_id}"], Idle) and d1.state[f"idle-{ask_id}"].open
    assert not posts_log.exists()

    # Restart BEFORE grace deadline: preserves deadline, emits nothing early.
    d1.log.db.close()
    now[0] = 1200.0
    d2 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d2.started()
    d2.resume()
    await settle(d2)
    assert d2.state[f"idle-{ask_id}"].wait == Wait(deadline=1000.0 + IDLE_GRACE)
    assert not posts_log.exists()

    # Cross grace deadline -> delivers ONCE via cci post to operator@ccu.
    now[0] = 1000.0 + IDLE_GRACE + 1.0
    d2.drain()
    await settle(d2)
    sent = [json.loads(line) for line in posts_log.read_text().splitlines() if line.strip()]
    assert len(sent) == 1
    assert sent[0]["argv"][:8] == ["post", "--drive", "ccu", "--lane", "lane-proj", "--kind", "report", "--id"]
    assert sent[0]["argv"][9:] == ["--to", "operator@ccu", "--path", "-"]
    assert ask_id in sent[0]["text"] and dec_id in sent[0]["text"] and "Resolve 78 decision rows" in sent[0]["text"]
    assert "77 open question records" in sent[0]["text"]
    assert d2.state[f"idle-{ask_id}"].reported is True and not d2.state[f"idle-{ask_id}"].open

    # Repeated checks, decision resurface, and daemon restart AFTER reporting emit NO duplicate.
    assert "Idle asks (1):" in spend.live(d2.state, now[0])
    dec_due = d2.state[dec_id].wait.deadline
    assert dec_due is not None
    now[0] = dec_due
    d2.drain()
    await settle(d2)
    d2.log.db.close()

    now[0] += 500.0
    d3 = Daemon(Log(db_path), execs, now=lambda: now[0])
    d3.started()
    d3.resume()
    await settle(d3)
    assert len(posts_log.read_text().splitlines()) == 1

    # New idle episode: answering decision wakes lane -> active (drops Idle) -> turn ends -> signals AGAIN once.
    d3.submit("decision.answered", dec_id, {"answer": "Wait for Friday"})
    await settle(d3)
    assert f"idle-{ask_id}" not in d3.state.subjects
    run2 = d3.state["lane-proj"].run
    assert run2 is not None
    now[0] += 30.0
    d3.submit("run.ended", run2, {"outcome": "ok"})
    await settle(d3)
    assert isinstance(d3.state[f"idle-{ask_id}"], Idle) and d3.state[f"idle-{ask_id}"].open
    now[0] += IDLE_GRACE + 1.0
    d3.drain()
    await settle(d3)
    all_sent = [json.loads(line) for line in posts_log.read_text().splitlines() if line.strip()]
    assert len(all_sent) == 2
    assert "Waits: none recorded" in all_sent[1]["text"]
    assert "77 open question records" in all_sent[1]["text"]
    d3.log.db.close()


def test_closing_ask_clearing_deliverable_repo_config_and_legacy_upgrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Closing ask drops Idle and prevents signal.
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship it", with_context=False)
    story.at = 10.0
    story("run.ended", run_id, outcome="ok")
    assert f"idle-{ask_id}" in story.state.subjects
    story("say", ask_id, doc=SAID, done=True)
    post_id = f"post-{story.state.seq}"
    story("post.published", post_id, ref="https://acme.slack.com/archives/C1/p9")
    assert not story.state[ask_id].open and f"idle-{ask_id}" not in story.state.subjects

    # Clearing deliverable drops Idle when no open context records exist.
    s2, ask2, run2 = open_deliverable_story(deliverable="Temp goal", with_context=False)
    s2.at = 10.0
    s2("run.ended", run2, outcome="ok")
    assert f"idle-{ask2}" in s2.state.subjects
    s2("ask.deliverable", ask2, deliverable="")
    assert f"idle-{ask2}" not in s2.state.subjects

    # Repo-configured deliverables[lane] triggers without ask.deliverable.
    monkeypatch.setitem(changes.REPOS, "o/r", Repo("o/r", {"deliverables": {"lane-proj": "Repo-level goal"}}))
    s3, ask3, run3 = open_deliverable_story(deliverable="", with_context=False)
    s3.at = 20.0
    s3("run.ended", run3, outcome="ok")
    assert isinstance(s3.state[f"idle-{ask3}"], Idle)
    assert "Repo-level goal" in spend.live(s3.state, 20.0)

    # Legacy saved state (no Idle rows) loads cleanly and daemon.started arms Idle after grace (no immediate burst).
    log = Log(tmp_path / "legacy.db")
    base = State().put(
        Lane(id="lane-leg", wait=OWNER, channel="C1"),
        Ask(id="ask-99", wait=OWNER, words="Old ask", source="ask-99", lane="lane-leg", deliverable="Finish old"),
    )
    log.db.execute("begin immediate")
    with log.db:
        log.persist(State(), base, {}, full=True)
    loaded = log.replay()
    assert "idle-ask-99" not in loaded.subjects
    state, effs = log.append(loaded, 5000.0, "daemon.started", "daemon", {"following": []})
    assert not any(e.kind == "operator.tell" for _, e in effs)
    assert state["idle-ask-99"] == Idle(
        id="idle-ask-99", wait=Wait(deadline=5000.0 + IDLE_GRACE), target="ask-99", lane="lane-leg"
    )
    log.db.close()


def test_idle_reuses_graph_state_for_blocked_and_unverified_dependencies() -> None:
    story, ask_id, run_id = open_deliverable_story(deliverable="Ship verified DAG", with_context=False)
    # Upstream task fails -> blocks downstream task.
    story("task", ask_id, brief="upstream", role="research")
    up_id, up_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("task", ask_id, brief="downstream", role="research", after=[up_id])
    down_id = f"task-{story.state.seq}"
    story("run.ended", run_id, outcome="ok")
    story("run.ended", up_run, outcome="failed", result="check failed")
    assert story.state[up_id].outcome == "failed"
    # End the coordinator wake caused by upstream failing.
    if story.state["lane-proj"].run:
        story("run.ended", story.state["lane-proj"].run, outcome="ok")

    # Downstream is blocked on failed upstream -> ask is IDLE (not queued!) and names the graph blocker.
    st, rem, waits = ask_activity(story.state, story.state[ask_id], at=100.0)
    assert st == "idle"
    assert any(f"{down_id} (blocked by {up_id}: failed)" in w for w in waits)
    assert isinstance(story.state.subjects.get(f"idle-{ask_id}"), Idle)
    assert f"blocked by {up_id}: failed" in spend.live(story.state, 100.0)

    # Rewiring downstream via task.updated unblocks and starts it, dropping Idle.
    story("task.updated", down_id, after=[])
    assert f"idle-{ask_id}" not in story.state.subjects
    assert ask_activity(story.state, story.state[ask_id], at=110.0)[0] == "active"

    # Separate ask waiting on a decision edge via --after reports idle with the decision under waits.
    s2, ask2, run2 = open_deliverable_story(deliverable="Decision gated", with_context=False)
    s2("decide", ask2, doc=QUESTION)
    dec2 = f"dec-{s2.state.seq}"
    s2("task", ask2, brief="gated", role="research", after=[dec2])
    s2("run.ended", run2, outcome="ok")
    st2, _, waits2 = ask_activity(s2.state, s2.state[ask2], at=50.0)
    assert st2 == "idle" and any(dec2 in w for w in waits2)
    assert isinstance(s2.state.subjects.get(f"idle-{ask2}"), Idle)


def test_idle_entries_handles_nonnumeric_ask_id_at_daemon_started(tmp_path: Path) -> None:
    log = Log(tmp_path / "nonnum.db")
    try:
        state = State().put(
            Lane(id="lane-a", wait=OWNER, channel="web/lane-a"),
            Ask(
                id="ask-custom",
                wait=OWNER,
                words="finish migration",
                source="ask-custom",
                lane="lane-a",
                deliverable="Ship it",
            ),
        )
        state, _ = log.append(state, 100.0, "daemon.started", "daemon", {"following": []})
        assert isinstance(state.subjects.get("idle-ask-custom"), Idle)
        assert [a.id for a, *_ in idle_entries(state, 100.0)] == ["ask-custom"]
    finally:
        log.db.close()


def _reference_ask_activity(state: State, ask: Ask, at: float = 0.0) -> tuple[str, list[str], list[str]]:
    kids, by, posts, recs = (
        reduce.live_by(state)[0],
        pages.runs_by(state),
        pages.posts_by(state),
        pages.open_records(state),
    )
    asks = [ask]
    for cur in asks:
        asks += [s for s in kids.get(cur.id, ()) if isinstance(s, Ask) and s.open and s not in asks]
    active = queued_w = False
    for a in asks:
        ln = state.subjects.get(a.lane or "")
        r = state.subjects.get(ln.run or "") if isinstance(ln, Lane) else None
        active |= a.lane is None or bool(a.wait and a.wait.deadline is not None)
        if isinstance(r, Run) and r.open and (not r.asks or a.id in r.asks):
            active, queued_w = active or r.held is None, queued_w or r.held is not None
        queued_w |= isinstance(ln, Lane) and bool(ln.pending) and (not ln.asks or a.id in ln.asks)
    raw = {s.id: s for a in asks for s in kids.get(a.id, ()) if not isinstance(s, Ask)}
    for s in [s for s in raw.values() if isinstance(s, Change)]:
        raw |= {
            c.id: c for i in (s.approval, s.bypass) if isinstance(c := state.subjects.get(i or ""), Decision) and c.open
        }
    decs, checks, exts, od, op, ot = [], [], [], [], [], []
    for s in raw.values():
        match s:
            case Run() if s.role != "judge":
                active, queued_w = active or s.held is None, queued_w or s.held is not None
            case Post():
                active = True
            case Task() if s.wait.deadline is not None and not s.wait.until:
                checks.append(f"{s.id} ({pages.due_at(state, s, at) or 'scheduled'})")
                ot.append(s.id)
            case Task() if s.role == "parent":
                exts.append(f"{s.id} (waiting on {', '.join(sorted(s.wait.until))})")
            case Task():
                ot.append(s.id)
                if any(r.held is None for r in by.get(s.id, ()) if r.open):
                    active = True
                elif blk := hosts.blocked_by(state, s):
                    if hosts.failed_ancestor(state, s):
                        exts.append(f"{s.id} (blocked by {', '.join(f'{k}: {v}' for k, v in blk.items())})")
                    else:
                        for d in blk:
                            if d not in raw and isinstance(dec := state.subjects.get(d), Decision) and dec.open:
                                decs.append(f"{d} ({pages.card_title(state, dec, 48) or d})")
                else:
                    queued_w = True
            case Decision() if not pages.rejected(state, s, posts):
                decs.append(f"{s.id} ({pages.card_title(state, s, 48) or s.id})")
                od += [] if type(s) is Approval else [s.id]
            case Change():
                op.append(s.id)
                cards = (
                    (c := raw.get(i or "")) and not pages.rejected(state, c, posts) for i in (s.approval, s.bypass)
                )
                if s.queued or not any(cards):
                    exts.append(
                        f"{s.id} ({s.why or ('queued to merge' if s.queued else f'PR {s.verdict or s.status}')})"
                    )
            case _ if not isinstance(s, Run | Decision):
                exts.append(f"{s.id} ({type(s).__name__.lower()})")
    grps = (("decision", od), ("PR", op), ("task", ot), ("child ask", [a.id for a in asks[1:]]))
    rem = [f"{len(x)} open {n}{'s' * (len(x) != 1)} ({', '.join(x[:3])}{', ...' * (len(x) > 3)})" for n, x in grps if x]
    rem += [f"{n} open {k} record{'s' * (n != 1)}" for k, n in sorted(recs.get(ask.lane or "", Counter()).items())]
    waits = [
        f"{k}: {', '.join(x[:3])}{f' (+{len(x) - 3})' * (len(x) > 3)}"
        for k, x in (("decision", decs), ("scheduled check", checks), ("external dependency", exts))
        if x
    ]
    return (
        ("active" if active else "queued" if queued_w else "idle"),
        rem or ["none recorded"],
        waits or ["none recorded"],
    )


def _reference_idle_entries(state: State, at: float = 0.0) -> list[tuple[Ask, str, list[str], list[str]]]:
    live = [
        a
        for a in state.live(Ask)
        if not a.deleted
        and a.lane in state.subjects
        and not reduce.lane_stopped(state, a.lane)
        and spend.answered_card(state, a) is None
    ]
    goals, recs = {a.id: context.deliverable_of(a) for a in live}, pages.open_records(state)
    has_goal = {a.lane for a in live if goals[a.id]}
    targets = [
        (a, goals[a.id])
        for a in sorted(live, key=lambda a: (hosts.seq(a.id), a.id))
        if goals[a.id] or (recs.get(a.lane) and a.parent is None and a.lane not in has_goal)
    ]
    return [(a, g, r, w) for a, g in targets for st, r, w in (_reference_ask_activity(state, a, at),) if st == "idle"]


def _assert_matches_reference(state: State, ask_id: str, at: float = 100.0) -> tuple[str, list[str], list[str]]:
    got = ask_activity(state, state[ask_id], at)
    assert got == _reference_ask_activity(state, state[ask_id], at)
    entries, ref_entries = idle_entries(state, at), _reference_idle_entries(state, at)
    assert entries == ref_entries
    assert [idle_text(*e) for e in entries] == [idle_text(*e) for e in ref_entries]
    assert [idle_text(*e, one_line=True) for e in entries] == [idle_text(*e, one_line=True) for e in ref_entries]
    return got


def test_differential_queued_behind_full_agent_and_job_pools_vs_failed_ancestors() -> None:
    # Full agent pool via real scheduler: task.wait == until(*other_runs) must stay queued, not idle.
    story = Story()
    story("budget.configured", BUDGET, **{**DEFAULT, "caps": {"2": 1}})
    story("lane.configured", "lane-a", channel="C1")
    story("lane.asked", "lane-a", text="Busy work", deliverable="Busy")
    ask_busy, run_coord = f"ask-{story.state.seq}", story.state["lane-a"].run
    assert run_coord is not None
    story("task", ask_busy, brief="occupies pool", role="research")
    busy_run = f"run-{story.state.seq}"
    story("run.ended", run_coord, outcome="ok")
    story("lane.asked", "lane-a", text="Waiting work", deliverable="Queued behind agent cap")
    ask_q, run_coord2 = f"ask-{story.state.seq}", story.state["lane-a"].run
    assert run_coord2 is not None
    story("task", ask_q, brief="queued behind cap", role="research")
    task_q = f"task-{story.state.seq}"
    story("run.ended", run_coord2, outcome="ok")
    assert story.state[task_q].wait == until(busy_run)
    st, _, _ = _assert_matches_reference(story.state, ask_q, story.at)
    assert st == "queued" and f"idle-{ask_q}" not in story.state.subjects

    # Full shared job pool via real scheduler: job task.wait == until(*job_runs) must stay queued, not idle.
    jstory = Story()
    jstory("budget.configured", BUDGET, **{**DEFAULT, "job_caps": 1})
    jstory("lane.configured", "lane-j", channel="C1")
    jstory("lane.asked", "lane-j", text="Job 1", deliverable="J1")
    ask_j1, r1 = f"ask-{jstory.state.seq}", jstory.state["lane-j"].run
    assert r1 is not None
    jstory("task", ask_j1, brief="first job", role="job", needs={"command": "echo 1", "host": "box"})
    job_run = f"run-{jstory.state.seq}"
    jstory("run.ended", r1, outcome="ok")
    jstory("lane.asked", "lane-j", text="Job 2", deliverable="J2")
    ask_j2, r2 = f"ask-{jstory.state.seq}", jstory.state["lane-j"].run
    assert r2 is not None
    jstory("task", ask_j2, brief="second job", role="job", needs={"command": "echo 2", "host": "box"})
    task_j2 = f"task-{jstory.state.seq}"
    jstory("run.ended", r2, outcome="ok")
    assert jstory.state[task_j2].wait == until(job_run)
    st_j, _, _ = _assert_matches_reference(jstory.state, ask_j2, jstory.at)
    assert st_j == "queued" and f"idle-{ask_j2}" not in jstory.state.subjects

    # Both cap=0/unscheduled task and failed-ancestor task carry task.wait == OWNER, yet diverge: queued vs idle.
    same_wait_queued = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-1"), words="Q", source="ask-1", lane="lane-a", deliverable="Ship"),
        Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="queued", role="research"),
    )
    same_wait_failed = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("task-2"), words="F", source="ask-1", lane="lane-a", deliverable="Ship"),
        Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="up", role="research", outcome="failed"),
        Task(id="task-2", wait=OWNER, ask="ask-1", lane="lane-a", brief="down", role="research", after=("task-1",)),
    )
    assert same_wait_queued["task-1"].wait == same_wait_failed["task-2"].wait == OWNER
    assert _assert_matches_reference(same_wait_queued, "ask-1")[0] == "queued"
    assert _assert_matches_reference(same_wait_failed, "ask-1") == (
        "idle",
        ["1 open task (task-2)"],
        ["external dependency: task-2 (blocked by task-1: failed)"],
    )

    # Transitive failed ancestor: task-3 waits on open task-2 (task-3.wait == until("task-2")), still idle.
    transitive = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="T", source="ask-1", lane="lane-a", deliverable="Ship"),
        Task(id="task-1", wait=None, ask="ask-1", lane="lane-a", brief="a", role="research", outcome="failed"),
        Task(id="task-2", wait=OWNER, ask="ask-1", lane="lane-a", brief="b", role="research", after=("task-1",)),
        Task(
            id="task-3", wait=until("task-2"), ask="ask-1", lane="lane-a", brief="c", role="research", after=("task-2",)
        ),
    )
    st_tr, rem_tr, waits_tr = _assert_matches_reference(transitive, "ask-1")
    assert st_tr == "idle" and rem_tr == ["2 open tasks (task-2, task-3)"]
    assert waits_tr == ["external dependency: task-2 (blocked by task-1: failed), task-3 (blocked by task-2: blocked)"]


def test_differential_live_parent_turns_sibling_turns_pending_wakes_and_side_work() -> None:
    # Sibling coordinator turn after settle(): ask-1.wait.until includes run-other, yet ask-1 MUST stay idle.
    settled_sibling = State().put(
        Lane(id="lane-a", wait=until("run-other"), channel="C1", run="run-other"),
        Ask(id="ask-1", wait=until("run-other"), words="Idle", source="ask-1", lane="lane-a", deliverable="Ship 1"),
        Ask(id="ask-2", wait=until("run-other"), words="Active", source="ask-2", lane="lane-a"),
        Run(
            id="run-other",
            wait=Wait(deadline=600.0),
            role="owner",
            about="lane-a",
            lane="lane-a",
            asks=frozenset({"ask-2"}),
        ),
    )
    assert "run-other" in settled_sibling["ask-1"].wait.until
    assert _assert_matches_reference(settled_sibling, "ask-1")[0] == "idle"

    # Lane-wide coordinator turn (empty r.asks): unheld -> active, held -> queued, even with ask.wait == OWNER.
    lane_wide_held = State().put(
        Lane(id="lane-a", wait=until("run-h"), channel="C1", run="run-h"),
        Ask(id="ask-1", wait=OWNER, words="Idle?", source="ask-1", lane="lane-a", deliverable="Ship"),
        Run(id="run-h", wait=until(BUDGET), role="owner", about="lane-a", lane="lane-a", held={"run": "run-h"}),
    )
    assert pages.ask_summaries(lane_wide_held, pages.runs_by(lane_wide_held))["ask-1"].status == "idle"
    assert _assert_matches_reference(lane_wide_held, "ask-1")[0] == "queued"

    # Pending lane wake: sibling-scoped pending does not hide idle; lane-wide pending makes ask queued.
    sibling_pending = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1", pending=(12,), asks=frozenset({"ask-2"})),
        Ask(id="ask-1", wait=OWNER, words="Idle", source="ask-1", lane="lane-a", deliverable="Ship"),
    )
    wide_pending = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1", pending=(12,), asks=frozenset()),
        Ask(id="ask-1", wait=OWNER, words="Queued", source="ask-1", lane="lane-a", deliverable="Ship"),
    )
    assert _assert_matches_reference(sibling_pending, "ask-1")[0] == "idle"
    assert _assert_matches_reference(wide_pending, "ask-1")[0] == "queued"

    # Parent ask + child ask on child lane: live parent turn keeps parent active; live child turn keeps both active;
    # when both quiet with child decision, parent reports child ask + decision.
    parent_live = State().put(
        Lane(id="lane-up", wait=until("run-up"), channel="C1", run="run-up"),
        Lane(id="lane-ch", wait=OWNER, channel="C1", parent="lane-up"),
        Ask(id="ask-p", wait=until("ask-c"), words="Parent", source="ask-p", lane="lane-up", deliverable="Root"),
        Ask(id="ask-c", wait=OWNER, words="Child", source="ask-c", lane="lane-ch", parent="ask-p", deliverable="Sub"),
        Run(id="run-up", wait=Wait(deadline=600.0), role="owner", about="lane-up", lane="lane-up"),
    )
    assert _assert_matches_reference(parent_live, "ask-p")[0] == "active"
    assert _assert_matches_reference(parent_live, "ask-c")[0] == "idle"

    child_live = State().put(
        Lane(id="lane-up", wait=OWNER, channel="C1"),
        Lane(id="lane-ch", wait=until("run-ch"), channel="C1", parent="lane-up", run="run-ch"),
        Ask(id="ask-p", wait=until("ask-c"), words="Parent", source="ask-p", lane="lane-up", deliverable="Root"),
        Ask(id="ask-c", wait=until("run-ch"), words="Child", source="ask-c", lane="lane-ch", parent="ask-p"),
        Run(id="run-ch", wait=Wait(deadline=600.0), role="owner", about="lane-ch", lane="lane-ch"),
    )
    assert _assert_matches_reference(child_live, "ask-p")[0] == "active"

    both_quiet = State().put(
        Lane(id="lane-up", wait=OWNER, channel="C1"),
        Lane(id="lane-ch", wait=OWNER, channel="C1", parent="lane-up"),
        Ask(id="ask-p", wait=until("ask-c"), words="Parent", source="ask-p", lane="lane-up", deliverable="Root"),
        Ask(id="ask-c", wait=until("dec-9"), words="Child", source="ask-c", lane="lane-ch", parent="ask-p"),
        Decision(id="dec-9", wait=OWNER, ask="ask-c", lane="lane-ch", doc=QUESTION),
    )
    assert _assert_matches_reference(both_quiet, "ask-p") == (
        "idle",
        ["1 open decision (dec-9)", "1 open child ask (ask-c)"],
        [f"decision: dec-9 ({QUESTION['title']})"],
    )

    # Child ask with role="parent" task while parent lane has a live turn still reports idle with parent-lane wait.
    parent_task_live_up = State().put(
        Lane(id="lane-up", wait=until("run-up"), channel="C1", run="run-up"),
        Lane(id="lane-ch", wait=OWNER, channel="C1", parent="lane-up"),
        Ask(id="ask-c", wait=until("task-p"), words="Sub", source="ask-c", lane="lane-ch", deliverable="Done"),
        Task(id="task-p", wait=until("lane-up"), ask="ask-c", lane="lane-ch", brief="Need ruling", role="parent"),
        Run(id="run-up", wait=Wait(deadline=600.0), role="owner", about="lane-up", lane="lane-up"),
    )
    assert _assert_matches_reference(parent_task_live_up, "ask-c") == (
        "idle",
        ["none recorded"],
        ["external dependency: task-p (waiting on lane-up)"],
    )

    # Side run (unheld -> active, held -> queued) and open draft/done Post (-> active).
    side_active = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(
            id="ask-1",
            wait=until("run-side"),
            words="Q",
            source="ask-1",
            lane="lane-a",
            front="run-side",
            deliverable="D",
        ),
        Run(id="run-side", wait=Wait(deadline=600.0), role="side", about="ask-1", lane="lane-a"),
    )
    side_held = side_active.put(
        Run(id="run-side", wait=until(BUDGET), role="side", about="ask-1", lane="lane-a", held={"run": "run-side"})
    )
    draft_post = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("post-1"), words="Q", source="ask-1", lane="lane-a", deliverable="D"),
        Post(id="post-1", wait=OWNER, about="ask-1", channel="C1", doc=SAID, at=10.0, done=True),
    )
    assert _assert_matches_reference(side_active, "ask-1")[0] == "active"
    assert _assert_matches_reference(side_held, "ask-1")[0] == "queued"
    assert _assert_matches_reference(draft_post, "ask-1")[0] == "active"


def test_differential_external_waits_decisions_timers_truncation_and_closed_lanes() -> None:
    # Open decision + active builder run -> active (even though ask_summaries prioritizes "waiting on you").
    dec_and_active = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("dec-1", "task-1"), words="Work", source="ask-1", lane="lane-a", deliverable="Ship"),
        Decision(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
        Task(id="task-1", wait=until("run-1"), ask="ask-1", lane="lane-a", brief="build", role="research"),
        Run(id="run-1", wait=Wait(deadline=600.0), role="research", about="task-1", lane="lane-a"),
    )
    assert pages.ask_summaries(dec_and_active, pages.runs_by(dec_and_active))["ask-1"].status == "waiting on you"
    assert _assert_matches_reference(dec_and_active, "ask-1")[0] == "active"

    # Open decision + queued task -> queued.
    dec_and_queued = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("dec-1", "task-1"), words="Work", source="ask-1", lane="lane-a", deliverable="Ship"),
        Decision(id="dec-1", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
        Task(id="task-1", wait=OWNER, ask="ask-1", lane="lane-a", brief="queued", role="research"),
    )
    assert _assert_matches_reference(dec_and_queued, "ask-1")[0] == "queued"

    # Rejected decision ignored; PR with queued=True + open Approval reports both decision and queued-to-merge;
    # PR with rejected Approval falls back to PR status; PR with PastQueue bypass counts in od + decs only.
    pr_states = [
        State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=until("dec-rej"), words="W", source="ask-1", lane="lane-a", deliverable="Ship"),
            Decision(id="dec-rej", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION),
            Post(id="post-r", wait=None, about="dec-rej", channel="C1", doc=QUESTION, at=1.0, returned=("bad",)),
        ),
        State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=until("o/r#1"), words="W", source="ask-1", lane="lane-a", deliverable="Ship"),
            Change(
                id="o/r#1",
                wait=OWNER,
                repo="o/r",
                number=1,
                ask="ask-1",
                lane="lane-a",
                head="abc",
                active=1.0,
                title="Queued PR",
                approval="o/r#1@abc",
                queued=True,
            ),
            Approval(id="o/r#1@abc", wait=OWNER, ask="ask-1", lane="lane-a", change="o/r#1", doc=QUESTION),
        ),
        State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=until("o/r#2"), words="W", source="ask-1", lane="lane-a", deliverable="Ship"),
            Change(
                id="o/r#2",
                wait=OWNER,
                repo="o/r",
                number=2,
                ask="ask-1",
                lane="lane-a",
                head="def",
                active=1.0,
                title="Rejected card PR",
                approval="o/r#2@def",
                why="checks red",
            ),
            Approval(id="o/r#2@def", wait=OWNER, ask="ask-1", lane="lane-a", change="o/r#2", doc=QUESTION),
            Post(id="post-r2", wait=None, about="o/r#2@def", channel="C1", doc=QUESTION, at=1.0, returned=("bad",)),
        ),
        State().put(
            Lane(id="lane-a", wait=OWNER, channel="C1"),
            Ask(id="ask-1", wait=until("o/r#3"), words="W", source="ask-1", lane="lane-a", deliverable="Ship"),
            Change(
                id="o/r#3",
                wait=OWNER,
                repo="o/r",
                number=3,
                ask="ask-1",
                lane="lane-a",
                head="ghi",
                active=1.0,
                title="Bypass PR",
                bypass="dec-byp",
            ),
            PastQueue(id="dec-byp", wait=OWNER, ask="ask-1", lane="lane-a", change="o/r#3", head="ghi", doc=QUESTION),
        ),
    ]
    assert _assert_matches_reference(pr_states[0], "ask-1") == ("idle", ["none recorded"], ["none recorded"])
    assert _assert_matches_reference(pr_states[1], "ask-1") == (
        "idle",
        ["1 open PR (o/r#1)"],
        ["decision: o/r#1@abc (Queued PR)", "external dependency: o/r#1 (queued to merge)"],
    )
    assert _assert_matches_reference(pr_states[2], "ask-1") == (
        "idle",
        ["1 open PR (o/r#2)"],
        ["external dependency: o/r#2 (checks red)"],
    )
    assert _assert_matches_reference(pr_states[3], "ask-1") == (
        "idle",
        ["1 open decision (dec-byp)", "1 open PR (o/r#3)"],
        [f"decision: dec-byp ({QUESTION['title']})"],
    )

    # Withdrawn decision blocker, external open decision on another ask, open non-Run/non-Decision subject,
    # ask-level deadline, open_records dedup/suppression, and >3 truncation wording.
    cross_and_ext = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=until("rec-1"), words="W", source="ask-1", lane="lane-a", deliverable="D"),
        Ask(id="ask-2", wait=until("dec-ext"), words="Other", source="ask-2", lane="lane-a"),
        Decision(id="dec-closed", wait=None, ask="ask-1", lane="lane-a", doc=QUESTION, closed="withdrawn"),
        Decision(id="dec-ext", wait=OWNER, ask="ask-2", lane="lane-a", doc=QUESTION),
        Task(id="task-w", wait=OWNER, ask="ask-1", lane="lane-a", brief="w", role="research", after=("dec-closed",)),
        Task(
            id="task-d",
            wait=until("dec-ext"),
            ask="ask-1",
            lane="lane-a",
            brief="d",
            role="research",
            after=("dec-ext",),
        ),
        Record(id="rec-1", wait=OWNER, kind="note", path="n.md", title="Pending", status="open", lane="lane-a"),
    )
    assert _assert_matches_reference(cross_and_ext, "ask-1") == (
        "idle",
        ["2 open tasks (task-w, task-d)"],
        [
            f"decision: dec-ext ({QUESTION['title']})",
            "external dependency: rec-1 (record), task-w (blocked by dec-closed: withdrawn)",
        ],
    )

    ask_deadline = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=Wait(deadline=500.0), words="W", source="ask-1", lane="lane-a", deliverable="D"),
    )
    assert _assert_matches_reference(ask_deadline, "ask-1")[0] == "active"

    many_decs = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="W", source="ask-1", lane="lane-a", deliverable="D"),
        *(Decision(id=f"dec-{i}", wait=OWNER, ask="ask-1", lane="lane-a", doc=QUESTION) for i in range(1, 5)),
    )
    assert _assert_matches_reference(many_decs, "ask-1") == (
        "idle",
        ["4 open decisions (dec-1, dec-2, dec-3, ...)"],
        [f"decision: dec-1 ({QUESTION['title']}), dec-2 ({QUESTION['title']}), dec-3 ({QUESTION['title']}) (+1)"],
    )

    # Open context record matched by both project prefix and r.lane is counted once; when another ask on the
    # same lane sets a deliverable, the deliverable-less root ask is not also reported.
    rec_dedup = State().put(
        Lane(id="lane-proj", wait=OWNER, channel="C1", context="o/docs:context/proj"),
        Ask(id="ask-1", wait=OWNER, words="Root", source="ask-1", lane="lane-proj"),
        Ask(id="ask-2", wait=OWNER, words="Goal", source="ask-2", lane="lane-proj", deliverable="Finish"),
        Record(id="proj/QN01", wait=None, kind="question", path="q1.md", title="Q1", status="open", lane="lane-proj"),
    )
    assert [a.id for a, *_ in idle_entries(rec_dedup, 100.0)] == ["ask-2"]
    assert _assert_matches_reference(rec_dedup, "ask-2") == ("idle", ["1 open question record"], ["none recorded"])

    # Closed/stopped lane, deleted ask, answered_card ask, and stale wake_idle drop.
    stopped_story, ask_s, run_s = open_deliverable_story(deliverable="Stop me", with_context=False)
    stopped_story.at = 100.0
    stopped_story("run.ended", run_s, outcome="ok")
    assert f"idle-{ask_s}" in stopped_story.state.subjects
    stopped_story.at = 120.0
    stop_effs = stopped_story("lane.stopped", "lane-proj", why="done")
    assert f"idle-{ask_s}" not in stopped_story.state.subjects
    assert not any(e.kind == "operator.tell" and "Idle ask" in e.data["text"] for e in stop_effs)
    assert idle_entries(stopped_story.state, 120.0) == _reference_idle_entries(stopped_story.state, 120.0) == []

    # Synthetic open ask on stopped lane, deleted ask, and answered_card ask are all excluded from idle_entries.
    excluded = State().put(
        Lane(id="lane-stop", wait=OWNER, channel="C1", stopped="halted"),
        Lane(id="lane-ok", wait=OWNER, channel="C1"),
        Ask(id="ask-stop", wait=OWNER, words="S", source="ask-stop", lane="lane-stop", deliverable="D"),
        Ask(id="ask-del", wait=OWNER, words="X", source="ask-del", lane="lane-ok", deliverable="D", deleted=True),
        Decision(id="dec-ans", wait=None, ask=None, lane="lane-ok", doc=QUESTION, answer="Yes"),
        Ask(id="ask-ans", wait=OWNER, words="Yes", source="dec-ans", lane="lane-ok", deliverable="D", about="dec-ans"),
    )
    assert idle_entries(excluded, 100.0) == _reference_idle_entries(excluded, 100.0) == []

    # Stale wake_idle when ask is no longer idle drops Idle and sends no operator.tell.
    stale_state = dec_and_active.put(Idle(id="idle-ask-1", wait=Wait(deadline=700.0), target="ask-1", lane="lane-a"))
    ev = Event(seq=99, at=700.0, kind="deadline.fired", subject="idle-ask-1", data={"deadline": 700.0})
    after_stale, stale_effs = wake_idle(stale_state, ev, stale_state["idle-ask-1"])
    assert "idle-ask-1" not in after_stale.subjects and stale_effs == []

    # watch_idle with unchanged subjects is a no-op except on daemon.started.
    noop_ev = Event(seq=100, at=800.0, kind="transport.heard", subject="daemon", data={})
    base_idle = State().put(
        Lane(id="lane-a", wait=OWNER, channel="C1"),
        Ask(id="ask-1", wait=OWNER, words="W", source="ask-1", lane="lane-a", deliverable="D"),
    )
    same_state, same_effs = watch_idle(base_idle, base_idle, noop_ev, [])
    assert same_state is base_idle and same_effs == []
    boot_ev = Event(seq=101, at=800.0, kind="daemon.started", subject="daemon", data={"following": []})
    boot_state, boot_effs = watch_idle(base_idle, base_idle, boot_ev, [])
    assert boot_effs == [] and boot_state["idle-ask-1"] == Idle(
        id="idle-ask-1", wait=Wait(deadline=800.0 + IDLE_GRACE), target="ask-1", lane="lane-a"
    )
