from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

from cc_unichat import changes, meta, spend
from cc_unichat.changes import Approval, Change, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Lane, Record, Run, State, Task, Wait, until
from cc_unichat.pages import IDLE_GRACE, Idle, ask_activity, idle_entries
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
    # Upstream contracted task finishes without evidence -> outcome='unverified' blocks downstream task.
    story(
        "task",
        ask_id,
        brief="upstream",
        role="research",
        deliverable="report",
        checks=[{"id": "ev", "kind": "evidence"}],
    )
    up_id, up_run = f"task-{story.state.seq}", f"run-{story.state.seq}"
    story("task", ask_id, brief="downstream", role="research", after=[up_id])
    down_id = f"task-{story.state.seq}"
    story("run.ended", run_id, outcome="ok")
    story("run.ended", up_run, outcome="ok", result="forgot evidence")
    assert story.state[up_id].outcome == "unverified"
    # End the coordinator wake caused by upstream failing verification.
    if story.state["lane-proj"].run:
        story("run.ended", story.state["lane-proj"].run, outcome="ok")

    # Downstream is blocked on unverified upstream -> ask is IDLE (not queued!) and names the graph blocker.
    st, rem, waits = ask_activity(story.state, story.state[ask_id], at=100.0)
    assert st == "idle"
    assert any(f"{down_id} (blocked by {up_id}: unverified)" in w for w in waits)
    assert isinstance(story.state.subjects.get(f"idle-{ask_id}"), Idle)
    assert f"blocked by {up_id}: unverified" in spend.live(story.state, 100.0)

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
