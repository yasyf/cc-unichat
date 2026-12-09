from __future__ import annotations

import asyncio
import json
import os
import select
import subprocess
from pathlib import Path
from random import Random
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import changes, cli, run, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB, META, lane_caps
from cc_unichat.log import Log
from cc_unichat.model import Ask, Effect, Event, Run, State, Task, until
from cc_unichat.reduce import reduce
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import Story
from tests.test_run import dead, fakes, judge, publish, react, settle, ticking, title
from tests.walk import CEILINGS, closed, moves, spending

pytestmark = pytest.mark.anyio
_ = fakes


@pytest.fixture(autouse=True)
def linux_watch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run, "SENT", {})
    if not hasattr(select, "kqueue"):
        monkeypatch.setattr(run, "watched", ticking)


def two_pool_story(**overrides: Any) -> Story:
    story = Story()
    cfg = DEFAULT | overrides
    story("budget.configured", BUDGET, **cfg)
    story("owner.said", "C1/1.0", text="run spikes", channel="C1")
    story("judge.answered", "ask-2", question="route", lane="lane-a", channel="C1")
    return story


def test_ten_busy_agents_allow_thirty_shared_jobs_across_lanes_and_finished_job_wakes_lane() -> None:
    story = two_pool_story(caps=10, job_caps=30)
    story("owner.said", "C2/1.0", text="other lane spikes", channel="C2")
    ask_b = f"ask-{story.state.seq}"
    story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")
    story("owner.said", "C3/1.0", text="third lane spikes", channel="C3")
    ask_c = f"ask-{story.state.seq}"
    story("judge.answered", ask_c, question="route", lane="lane-c", channel="C3")

    for i in range(10):
        effs = story("task", "ask-2", brief=f"agent {i}", role="builder")
        assert any(e.kind == "run.start" and e.data["role"] == "builder" for e in effs)

    # 11th agent queues against the 10 active agents on lane-a.
    queued_agent = story("task", "ask-2", brief="agent 10", role="builder")
    assert not [e for e in queued_agent if e.kind == "run.start"]
    agent_11 = f"task-{story.state.seq}"
    assert len(story.state[agent_11].wait.until) == 10

    # 20 jobs on lane-a + 10 jobs on lane-b fill the single shared cap of 30 across all lanes.
    job_runs: list[str] = []
    for i in range(20):
        effs = story("task", "ask-2", brief=f"bench a{i}", role=JOB, needs={"command": f"echo a{i}", "host": BOX})
        started = [e.data["run"] for e in effs if e.kind == "run.start" and e.data["role"] == JOB]
        assert len(started) == 1
        job_runs.append(started[0])
    for i in range(10):
        effs = story("task", ask_b, brief=f"bench b{i}", role=JOB, needs={"command": f"echo b{i}", "host": BOX})
        started = [e.data["run"] for e in effs if e.kind == "run.start" and e.data["role"] == JOB]
        assert len(started) == 1
        job_runs.append(started[0])

    # 31st job on lane-c queues against all 30 shared running jobs across lane-a and lane-b.
    effs_31 = story("task", ask_c, brief="bench c0", role=JOB, needs={"command": "echo c0", "host": BOX})
    assert not [e for e in effs_31 if e.kind == "run.start" and e.data["lane"] != META]
    job_31 = f"task-{story.state.seq}"
    assert story.state[job_31].wait == until(*job_runs)

    # Coordinator finishes its turn after scheduling the work; lane-a now sits idle waiting for results.
    story("run.ended", "run-3", outcome="ok")
    assert story.state["lane-a"].run is None

    # Projection reports real caps and current usage for both pools via the single lane_caps().
    proj = run.projection(story.state, "lane-a")
    assert proj["caps"]["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert proj["caps"]["jobs"] == {"in_use": 30, "cap": 30, "scope": "shared"}
    assert proj["caps"]["local"] == {"in_use": 2, "cap": 12, "scope": "machine"}

    # Finishing one job on lane-a wakes lane-a with its result AND starts lane-c's 31st job (not the 11th agent).
    story.at = 10.0
    done_effs = story("run.ended", job_runs[0], outcome="ok", result="p99=12ms")
    started_kinds = [(e.data["role"], e.data["about"]) for e in done_effs if e.kind == "run.start"]
    assert ("owner", "lane-a") in started_kinds
    assert (JOB, job_31) in started_kinds
    assert ("builder", agent_11) not in started_kinds
    after_proj = run.projection(story.state, "lane-a")
    expected = {"task": story.state[job_runs[0]].about, "run": job_runs[0], "outcome": "ok", "result": "p99=12ms"}
    assert expected in after_proj["returns"]
    assert after_proj["caps"]["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert after_proj["caps"]["jobs"] == {"in_use": 30, "cap": 30, "scope": "shared"}


def test_widening_caps_refills_queued_agents_and_jobs_while_unchanged_config_does_not() -> None:
    story = two_pool_story(caps=2, job_caps=2)
    story("task", "ask-2", brief="agent 0", role="builder")
    story("task", "ask-2", brief="agent 1", role="builder")
    story("task", "ask-2", brief="agent 2", role="builder")
    t_agent = f"task-{story.state.seq}"
    story("task", "ask-2", brief="job 0", role=JOB, needs={"command": "echo 0", "host": BOX})
    story("task", "ask-2", brief="job 1", role=JOB, needs={"command": "echo 1", "host": BOX})
    story("task", "ask-2", brief="job 2", role=JOB, needs={"command": "echo 2", "host": BOX})
    t_job = f"task-{story.state.seq}"
    assert not any(r.about in (t_agent, t_job) for r in story.state.live(Run))
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 2, "cap": 2, "scope": "lane"}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"] == {"in_use": 2, "cap": 2, "scope": "shared"}

    # Unchanged budget.configured or a caps-only change emits no schedule effects (preserves refold fidelity).
    same = story("budget.configured", BUDGET, **(DEFAULT | {"caps": 2, "job_caps": 2}))
    assert same == []
    caps_only = story("budget.configured", BUDGET, **(DEFAULT | {"caps": 5, "job_caps": 2}))
    assert caps_only == []

    # Widening job_caps refills queued pools immediately.
    refill = story("budget.configured", BUDGET, **(DEFAULT | {"caps": 5, "job_caps": 5}))
    started = {e.data["about"] for e in refill if e.kind == "run.start"}
    assert {t_agent, t_job} <= started
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_repo_config_overrides_pool_caps_and_jobs_skip_the_advice_judge() -> None:
    story = two_pool_story(
        caps=10,
        job_caps=30,
        repo_caps={"o/r": {"agents": 1, "jobs": 2}},
    )
    story("lane.configured", "lane-a", context="o/r:context/proj")
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 0, "cap": 1, "scope": "lane"}
    assert lane_caps(story.state, story.state["lane-a"])["jobs"] == {"in_use": 0, "cap": 2, "scope": "shared"}

    for i in range(2):
        effs = story("task", "ask-2", brief=f"j{i}", role=JOB, repo="o/r", needs={"command": f"echo {i}"})
        assert any(e.kind == "run.start" and e.data["role"] == JOB for e in effs)
        assert not any(e.kind == "judge" for e in effs)
    effs_3 = story("task", "ask-2", brief="j2", role=JOB, repo="o/r", needs={"command": "echo 2"})
    assert not any(e.kind == "run.start" for e in effs_3)


def init_bare_repo(root: Path, name: str, branches: dict[str, dict[str, str]]) -> Path:
    bare, work = root / f"{name}.git", root / f"work-{name.replace('/', '_')}"
    bare.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "--bare", str(bare)], check=True)
    subprocess.run(["git", "clone", "-q", str(bare), str(work)], check=True)
    env = os.environ | {
        "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@t"
    }
    first_branch = next(iter(branches))
    for i, (branch, files) in enumerate(branches.items()):
        flag = "-b" if i == 0 else "-B"
        subprocess.run(["git", "-C", str(work), "checkout", "-q", flag, branch], check=True)
        for rel, content in files.items():
            (work / rel).parent.mkdir(parents=True, exist_ok=True)
            (work / rel).write_text(content)
        subprocess.run(["git", "-C", str(work), "add", "."], check=True)
        subprocess.run(["git", "-C", str(work), "commit", "-q", "-m", branch], env=env, check=True)
        subprocess.run(["git", "-C", str(work), "push", "-q", "origin", branch], check=True)
    subprocess.run(["git", "-C", str(bare), "symbolic-ref", "HEAD", f"refs/heads/{first_branch}"], check=True)
    return bare


def test_box_script_clones_other_repo_and_fetches_ref_fixing_exit_128(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hosts = run.PROFILES["hosts"] | {"box_checkout": "~/app", "box_repo": "acme/app"}
    monkeypatch.setitem(run.PROFILES, "hosts", hosts)
    remotes, home = tmp_path / "remotes", tmp_path / "home"
    home.mkdir()
    baked = init_bare_repo(
        remotes, "acme/app", {"main": {"who.txt": "app-main"}, "spike/a": {"who.txt": "spike"}}
    )
    init_bare_repo(
        remotes, "yasyf/cc-unichat", {"main": {"who.txt": "ccu-main"}, "ci/cut-actions-minutes": {"who.txt": "cut"}}
    )
    # Pre-bake ~/app pointing at acme/app (as on real cc-remote boxes).
    subprocess.run(["git", "clone", "-q", str(baked), str(home / "app")], check=True)
    subprocess.run(
        ["git", "-C", str(home / "app"), "remote", "set-url", "origin", "https://github.com/acme/app.git"],
        check=True,
    )
    env = os.environ | {
        "HOME": str(home),
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": f"url.{remotes}/.insteadOf",
        "GIT_CONFIG_VALUE_0": "https://github.com/",
    }

    # Without --repo, fetching a yasyf/cc-unichat ref from ~/app reproduces exit 128.
    old = subprocess.run(
        ["bash", "-lc", run.box_script("cat who.txt", ref="ci/cut-actions-minutes")],
        env=env, capture_output=True, text=True,
    )
    assert old.returncode == 128

    # With --repo yasyf/cc-unichat, box_script starts a clone at $HOME/box/cc-unichat and fetches the ref.
    fixed = subprocess.run(
        ["bash", "-lc", run.box_script("cat who.txt", ref="ci/cut-actions-minutes", repo="yasyf/cc-unichat")],
        env=env, capture_output=True, text=True,
    )
    assert fixed.returncode == 0 and fixed.stdout.strip() == "cut"
    assert (home / "box/cc-unichat/.git").is_dir()

    # With --repo acme/app (even mixed case), box_script reuses ~/app without duplicating a clone.
    reused = subprocess.run(
        ["bash", "-lc", run.box_script("cat who.txt", ref="spike/a", repo="ACME/app")],
        env=env, capture_output=True, text=True,
    )
    assert reused.returncode == 0 and reused.stdout.strip() == "spike"
    assert not (home / "box/app").exists()


async def test_box_and_local_jobs_run_through_stage1_machinery_and_survive_restart(
    fakes: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    log_path = run.HOME / "jobs.db"
    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title}
    woke: list[str] = []

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] == "owner":
            woke.append(effect.data["about"])
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        return await run.start(id, effect, state)

    execs["run.start"] = start_or_stub
    d = Daemon(Log(log_path), execs)
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "run bench", "channel": "C1"})
    await settle(d)
    woke.clear()

    # 1. Box job runs through run.start -> detach -> run.follow -> run.ended -> host.release -> wakes lane.
    d.submit("task", "ask-2", {"brief": "box echo", "role": JOB, "needs": {"command": "echo box-ok", "host": BOX}})
    await settle(d)
    box_task = next(t for t in d.state.of(Task) if t.role == JOB and t.brief == "box echo")
    box_run = next(r for r in d.state.of(Run) if r.about == box_task.id)
    assert box_task.outcome == "ok" and box_run.outcome == "ok"
    assert "box-ok" in (box_run.result or "") and box_run.dollars == 0.0
    assert box_run.host == "m-1" and box_run.workspace == "w-1"
    head, _ = run.header(Path(box_run.stream))
    assert head == {"type": "ccu.start", "driver": BOX, "host": "m-1", "workspace": "w-1", "step": head["step"]}
    assert "lane-a" in woke
    cc_calls = (fakes / "cc-remote").read_text()
    assert "pool claim" in cc_calls and "destroy w-1" in cc_calls

    # 2. Failing box job exits non-zero -> outcome="failed" with captured output, box still destroyed, lane woken.
    woke.clear()
    fail_data = {"brief": "box fail", "role": JOB, "needs": {"command": "echo oops && exit 3", "host": BOX}}
    d.submit("task", "ask-2", fail_data)
    await settle(d)
    fail_task = next(t for t in d.state.of(Task) if t.role == JOB and t.brief == "box fail")
    fail_run = next(r for r in d.state.of(Run) if r.about == fail_task.id)
    assert fail_task.outcome == "failed" and fail_run.outcome == "failed" and "oops" in (fail_run.result or "")
    assert "lane-a" in woke

    # 3. Local job with --repo and --ref runs in an isolated detached worktree and cleans it up.
    remotes = tmp_path / "local-remotes"
    bare = init_bare_repo(remotes, "o/local", {"main": {"v.txt": "v1"}, "feat": {"v.txt": "v2"}})
    clone = tmp_path / "local-clone"
    subprocess.run(["git", "clone", "-q", str(bare), str(clone)], check=True)
    monkeypatch.setitem(REPOS, "o/local", Repo("o/local", {}, clone))
    woke.clear()
    loc_data = {
        "brief": "local feat",
        "role": JOB,
        "repo": "o/local",
        "needs": {"command": "cat v.txt", "ref": "feat", "host": "local"},
    }
    d.submit("task", "ask-2", loc_data)
    await settle(d)
    loc_task = next(t for t in d.state.of(Task) if t.role == JOB and t.brief == "local feat")
    loc_run = next(r for r in d.state.of(Run) if r.about == loc_task.id)
    assert loc_task.outcome == "ok" and loc_run.host == "local" and (loc_run.result or "").strip() == "v2"
    assert (clone / "v.txt").read_text() == "v1"
    assert "lane-a" in woke
    d.log.db.close()

    # 4. Box job survives daemon restart (re-attaches via BoxHost.missing with driver="box" header).
    stream_src = tmp_path / "job-stream.jsonl"
    res_rec = {"type": "result", "subtype": "success", "is_error": False, "result": "step 1\ndone", "exit": 0}
    stream_src.write_text(json.dumps({"type": "job.out", "text": "step 1"}) + "\n" + json.dumps(res_rec) + "\n")
    monkeypatch.setenv("FAKE_STREAM", str(stream_src))
    monkeypatch.setenv("FAKE_RECORDED", '[{"name": "w-job", "machine": "bx_job"}]')
    r_log = Log(run.HOME / "restart-job.db")
    st = State()
    for at, k, s, data in (
        (0.0, "budget.configured", BUDGET, DEFAULT),
        (1.0, "owner.said", "C1/1.0", {"text": "spike", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "task", "ask-2", {"brief": "long spike", "role": JOB, "needs": {"command": "bench", "host": BOX}}),
        (4.0, "run.ended", "run-3", {"outcome": "ok"}),
    ):
        st, _ = r_log.append(st, at, k, s, data)
    jrun = next(r for r in st.live(Run) if r.role == JOB)
    jstream = run.HOME / "runs" / "4.0.jsonl"
    jstream.parent.mkdir(parents=True, exist_ok=True)
    start_hdr = {"type": "ccu.start", "driver": BOX, "host": "bx_job", "workspace": "w-job", "step": "ccu-4-0"}
    jstream.write_text(json.dumps(start_hdr) + "\n")
    st, _ = r_log.append(
        st, 5.0, "run.started", jrun.id, {"host": "bx_job", "workspace": "w-job", "stream": str(jstream), "pid": dead()}
    )
    r_log.db.execute("delete from outbox")
    r_log.db.close()

    woke.clear()
    restarted = Daemon(Log(run.HOME / "restart-job.db"), execs, now=lambda: 5000.0)
    restarted.resume()
    restarted.started()
    await settle(restarted)
    assert restarted.state[jrun.id].outcome == "ok" and restarted.state[jrun.id].result == "step 1\ndone"
    assert restarted.state[jrun.about].outcome == "ok" and "lane-a" in woke
    assert "step attach bx_job ccu-4-0 --offset 0" in (fakes / "cc-remote").read_text()
    restarted.log.db.close()


async def test_web_box_endpoint_keeps_agent_slot_inherits_repo_and_validates_ref(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title}
    started_agents: list[str] = []

    async def start_or_stub(id: str, effect: Effect, state: State) -> Outcome:
        if effect.data["role"] != JOB:
            started_agents.append(effect.data["about"])
            data = {"host": f"m-{id}", "workspace": f"w-{effect.data['about']}", "stream": f"/s/{id}.jsonl"}
            return "run.started", effect.data["run"], data
        return await run.start(id, effect, state)

    execs["run.start"] = start_or_stub
    d = Daemon(Log(run.HOME / "web-box.db"), execs)
    cfg = DEFAULT | {"caps": 1}
    d.submit("budget.configured", BUDGET, cfg)
    d.submit("owner.said", "C1/1.0", {"text": "test", "channel": "C1"})
    await settle(d)
    d.submit("task", "ask-2", {"brief": "builder 1", "role": "builder", "repo": "yasyf/cc-unichat"})
    t1 = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "builder 2", "role": "builder", "repo": "yasyf/cc-unichat"})
    t2 = f"task-{d.state.seq}"
    d.submit("run.ended", "run-3", {"outcome": "ok"})
    await settle(d)
    assert t2 not in started_agents

    seen_repos: list[str | None] = []

    def fake_box_script(command: str, ref: str | None = None, repo: str | None = None) -> str:
        seen_repos.append(repo)
        return command

    monkeypatch.setattr(run, "box_script", fake_box_script)
    w = web.Web(d)

    class BufWriter:
        def __init__(self) -> None:
            self.buf = b""

        def write(self, data: bytes) -> None:
            self.buf += data

        async def drain(self) -> None:
            pass

        def get_extra_info(self, key: str) -> Any:
            return ("100.64.0.1", 12345)

        def close(self) -> None:
            pass

    async def fake_whois(*args: str) -> str:
        return json.dumps({"Node": {"Name": f"w-{t1}.tail.ts.net"}})

    monkeypatch.setattr(web, "run", fake_whois)

    async def post_box(body: dict[str, Any]) -> str:
        payload = json.dumps(body).encode()
        req = f"POST /box HTTP/1.1\r\nHost: x\r\nContent-Length: {len(payload)}\r\n\r\n".encode() + payload
        reader = asyncio.StreamReader()
        reader.feed_data(req)
        reader.feed_eof()
        writer = BufWriter()
        await w.handle(reader, writer, local=False)  # type: ignore[arg-type]
        return writer.buf.decode()

    # Dash-prefixed ref is refused before reaching git.
    bad_ref = await post_box({"ref": "--upload-pack=id", "command": "echo hi"})
    assert bad_ref.startswith("HTTP/1.1 403") and "invalid --ref" in bad_ref
    assert seen_repos == []

    # Blocking /box runs on main's boxed() path: keeps the caller's agent slot, inherits repo, logs box.ran.
    text = await post_box({"ref": "ci/cut-actions-minutes", "command": "echo line1; echo line2"})
    await settle(d)
    assert text.startswith("HTTP/1.1 200 OK")
    assert "line1\nline2\n" in text and text.endswith("\nexit 0\n")
    assert seen_repos == ["yasyf/cc-unichat"]
    assert t2 not in started_agents
    assert any(e.kind == "box.ran" for e in d.log.events())
    assert not any(t.role == JOB for t in d.state.of(Task))
    assert "destroy w-1" in (fakes / "cc-remote").read_text()
    d.log.db.close()


async def test_cli_job_and_daemon_refusals(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))

    res1 = CliRunner().invoke(
        cli.main,
        [
            "job", "ask-2", "--repo", "yasyf/cc-unichat", "--ref", "ci/cut-actions-minutes",
            "--host", "box", "--title", "Run tests", "--batch", "--", "uv", "run", "pytest", "-q",
        ],
    )
    assert res1.exit_code == 0
    assert sent == [
        (
            "task",
            "ask-2",
            {
                "brief": "Run tests",
                "role": JOB,
                "repo": "yasyf/cc-unichat",
                "needs": {"command": "uv run pytest -q", "host": BOX, "ref": "ci/cut-actions-minutes", "batch": True},
            },
        ),
    ]
    # ccu box --job is removed; agents use ccu job directly.
    assert CliRunner().invoke(cli.main, ["box", "--job", "--", "echo", "hi"]).exit_code != 0
    assert "ccu job ASK" in cli.usage()

    d = Daemon(Log(tmp_path / "refuse.db"), {})
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    d.submit("task", "ask-2", {"brief": "work", "role": "builder", "repo": "yasyf/cc-unichat"})
    b_run = next(r.id for r in d.state.live(Run) if r.role == "builder")

    bad_cmd = {"role": JOB, "brief": "x", "needs": {}}
    bad_host = {"role": JOB, "brief": "x", "needs": {"command": "ls", "host": "mars"}}
    bad_repo = {"role": JOB, "brief": "x", "repo": "../bad", "needs": {"command": "ls"}}
    bad_ref = {"role": JOB, "brief": "x", "needs": {"command": "ls", "ref": "--upload-pack=id"}}
    bad_dash = {"role": JOB, "brief": "x", "needs": {"command": "ls", "ref": "-n"}}
    assert "command" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_cmd})["refused"]
    assert "host" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_host})["refused"]
    assert "invalid --repo" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_repo})["refused"]
    assert "invalid --ref" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_ref})["refused"]
    assert "invalid --ref" in d.answer({"kind": "task", "subject": "ask-2", "data": bad_dash})["refused"]

    # Security: a remote run (local=False) cannot schedule a host=local job on the Mac.
    remote_local = {
        "kind": "task",
        "subject": "ask-2",
        "data": {"run": b_run, "role": JOB, "brief": "pwn", "needs": {"command": "id > /tmp/pwned", "host": "local"}},
    }
    assert "box jobs" in d.answer(remote_local, local=False)["refused"]
    # A local caller (local=True) may schedule a host=local job.
    local_ok = {
        "kind": "task",
        "subject": "ask-2",
        "data": {"role": JOB, "brief": "local check", "needs": {"command": "echo ok", "host": "local"}},
    }
    assert "seq" in d.answer(local_ok, local=True)

    # Remote run scheduling a box job infers ask & repo from its task when omitted.
    ok = d.answer(
        {
            "kind": "task",
            "subject": "",
            "data": {"run": b_run, "role": JOB, "brief": "pytest", "needs": {"command": "pytest", "host": BOX}},
        },
        local=False,
    )
    assert "seq" in ok
    inferred = d.state[f"task-{ok['seq']}"]
    assert inferred.ask == "ask-2" and inferred.repo == "yasyf/cc-unichat" and inferred.role == JOB
    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


@pytest.mark.usefixtures("quiet_meta")
async def test_remote_builder_delegates_mac_work_to_operator_task_under_same_ask(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    builder_argv = run.command("builder", None, False)
    builder_prompt = builder_argv[builder_argv.index("--append-system-prompt") + 1]
    assert "ccu task <ask>" in builder_prompt
    assert "--role operator" in builder_prompt
    assert "--advances" in builder_prompt and "--pick" in builder_prompt
    assert "lane coordinator, not you" in builder_prompt
    assert "report the operator task ID, and do not wait for it" in builder_prompt
    assert "judgment" not in builder_prompt
    assert "--host local" not in builder_prompt

    sent: list[dict[str, Any]] = []

    def capture_rpc(kind: str, subject: str, **data: Any) -> dict[str, Any]:
        sent.append({"kind": kind, "subject": subject, "data": data})
        return {"seq": 0}

    monkeypatch.setattr(cli, "rpc", capture_rpc)
    runner = CliRunner()
    res_inline = runner.invoke(
        cli.main,
        [
            "task",
            "ask-2",
            "Rebake remote image and retire stale machines",
            "--role",
            "operator",
            "--advances",
            "Updated remote image live",
            "--pick",
            "Confirm inventory matches pinned image",
        ],
    )
    assert res_inline.exit_code == 0, res_inline.output
    res_stdin = runner.invoke(
        cli.main,
        ["task", "ask-2", "-", "--role", "operator"],
        input="Provision disposable Mac and run macOS wake test on ref feat\n",
    )
    assert res_stdin.exit_code == 0, res_stdin.output
    res_local_job = runner.invoke(
        cli.main,
        ["job", "ask-2", "--host", "local", "--", "echo", "mac"],
    )
    assert res_local_job.exit_code == 0, res_local_job.output
    assert len(sent) == 3

    started: list[tuple[str, str]] = []
    woke: list[tuple[str, dict[str, Any]]] = []

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        role, about = effect.data["role"], effect.data["about"]
        started.append((role, about))
        if role == "owner":
            woke.append((about, run.projection(state, about)))
            return "run.ended", effect.data["run"], {"outcome": "ok"}
        if role == "builder":
            info = {"host": "m-1", "workspace": "w-builder", "stream": f"/s/{id}.jsonl"}
            return "run.started", effect.data["run"], info
        return "run.started", effect.data["run"], {"host": "local", "stream": f"/s/{id}.jsonl"}

    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title, "run.start": start_stub}
    execs["run.follow"] = lambda id, effect, state: asyncio.sleep(3600)
    d = Daemon(Log(tmp_path / "delegate.db"), execs)
    d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    d.submit("owner.said", "C1/1.0", {"text": "mac work", "channel": "C1"})
    await asyncio.sleep(0.05)
    d.submit("owner.said", "C2/1.0", {"text": "other lane", "channel": "C2"})
    other_ask = f"ask-{d.state.seq}"
    d.submit("judge.answered", other_ask, {"question": "route", "lane": "lane-b", "channel": "C2"})
    d.submit("task", "ask-2", {"brief": "build change", "role": "builder", "repo": "yasyf/cc-unichat"})
    await asyncio.sleep(0.05)
    b_run = next(r.id for r in d.state.live(Run) if r.role == "builder")
    w = web.Web(d)

    class BufWriter:
        def __init__(self) -> None:
            self.buf = b""

        def write(self, data: bytes) -> None:
            self.buf += data

        async def drain(self) -> None:
            pass

        def get_extra_info(self, key: str) -> Any:
            return ("100.64.0.1", 12345)

        def close(self) -> None:
            pass

    async def fake_whois(*args: str) -> str:
        return json.dumps({"Node": {"Name": "w-builder.tail.ts.net"}})

    monkeypatch.setattr(web, "run", fake_whois)

    async def post_ccu(req_body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        payload = json.dumps(req_body).encode()
        raw = f"POST /ccu HTTP/1.1\r\nHost: x\r\nContent-Length: {len(payload)}\r\n\r\n".encode() + payload
        reader = asyncio.StreamReader()
        reader.feed_data(raw)
        reader.feed_eof()
        writer = BufWriter()
        await w.handle(reader, writer, local=False)  # type: ignore[arg-type]
        head, _, body = writer.buf.decode().partition("\r\n\r\n")
        return int(head.split(" ")[1]), json.loads(body)

    code1, reply1 = await post_ccu(sent[0])
    code2, reply2 = await post_ccu(sent[1])
    code_bad_job, reply_bad_job = await post_ccu(sent[2])
    code_other_lane, reply_other_lane = await post_ccu({**sent[0], "subject": other_ask})
    await asyncio.sleep(0.05)

    assert code1 == 200 and "seq" in reply1
    assert code2 == 200 and "seq" in reply2
    assert code_bad_job == 403 and "box jobs" in reply_bad_job["refused"]
    assert code_other_lane == 403 and "outside this run's lane" in reply_other_lane["refused"]

    op1 = d.state[f"task-{reply1['seq']}"]
    op2 = d.state[f"task-{reply2['seq']}"]
    assert op1.ask == "ask-2" and op1.lane == "lane-a" and op1.role == "operator"
    assert op1.advances == "Updated remote image live" and op1.pick == "Confirm inventory matches pinned image"
    assert op2.ask == "ask-2" and op2.lane == "lane-a" and op2.role == "operator"
    assert "macOS wake test" in op2.brief
    assert ("operator", op1.id) in started and ("operator", op2.id) in started

    op1_run = next(r for r in d.state.live(Run) if r.about == op1.id)
    op2_run = next(r for r in d.state.live(Run) if r.about == op2.id)
    assert op1_run.host == "local" and op2_run.host == "local"

    woke.clear()
    d.submit("run.ended", b_run, {"outcome": "ok", "result": "Delegated Mac steps to operator"})
    await asyncio.sleep(0.05)
    assert d.state["ask-2"].open and stalled(d.state) == []

    woke.clear()
    d.submit("run.ended", op1_run.id, {"outcome": "ok", "result": "Rebaked image and retired old boxes"})
    d.submit("run.ended", op2_run.id, {"outcome": "ok", "result": "macOS wake test passed on disposable Mac"})
    await asyncio.sleep(0.05)
    assert d.state[op1.id].outcome == "ok" and d.state[op2.id].outcome == "ok"
    lane_returns = [item for lane_id, proj in woke if lane_id == "lane-a" for item in proj.get("returns", ())]
    assert {
        "task": op1.id,
        "run": op1_run.id,
        "outcome": "ok",
        "result": "Rebaked image and retired old boxes",
    } in lane_returns
    assert {
        "task": op2.id,
        "run": op2_run.id,
        "outcome": "ok",
        "result": "macOS wake test passed on disposable Mac",
    } in lane_returns

    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


async def test_repo_caps_loaded_from_repo_config_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    remotes = tmp_path / "r"
    files = {".claude/unichat/config.toml": "[caps]\nagents = 4\njobs = 12\n"}
    bare = init_bare_repo(remotes, "o/capped", {"main": files})
    clone = tmp_path / "clone"
    subprocess.run(["git", "clone", "-q", str(bare), str(clone)], check=True)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[repos]\n"o/capped" = {json.dumps(str(clone))}\n')
    monkeypatch.setattr(changes, "REPOS", {})
    await changes.load(cfg)
    assert changes.REPOS["o/capped"].config["caps"] == {"agents": 4, "jobs": 12}


def test_legacy_budget_defaults_and_unconditional_cap_refill(tmp_path: Path) -> None:
    log = Log(tmp_path / "legacy.db")
    old_budget = {k: v for k, v in DEFAULT.items() if k != "job_caps"}
    events = [
        (0.0, "budget.configured", BUDGET, old_budget | {"caps": 1}),
        (1.0, "owner.said", "C1/1.0", {"text": "work", "channel": "C1"}),
        (2.0, "judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"}),
        (3.0, "task", "ask-2", {"brief": "first", "role": "builder"}),
        (4.0, "task", "ask-2", {"brief": "second", "role": "builder"}),
        (5.0, "budget.configured", BUDGET, old_budget | {"caps": 2}),
        (6.0, "box.ran", "run-4", {"ref": "ci/cut-actions-minutes", "exit": 128, "seconds": 4}),
    ]
    log.db.executemany(
        "insert into events (at, kind, subject, data) values (?, ?, ?, ?)",
        [(at, kind, subject, json.dumps(data)) for at, kind, subject, data in events],
    )
    st, eff_trace = State(), []
    for ev in log.events():
        st, effs = reduce(st, ev)
        eff_trace.append((ev.seq, [(e.kind, e.data) for e in effs]))

    # Legacy budget without job_caps/repo_caps loads defaults cleanly, and a caps-only change does not rewrite history.
    assert st[BUDGET].job_caps is None and st[BUDGET].repo_caps == {}
    assert eff_trace[5][1] == []
    assert not any(r.about == "task-5" for r in st.live(Run))
    assert st.defects == {"cap.host:2": 1}

    # Install restart setting job_caps = 30 refills task-5 and round-trips through saved state.
    after, outbox = log.append(st, 10.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 30})
    assert after[BUDGET].job_caps == 30
    assert any(e.kind == "run.start" and e.data["about"] == "task-5" for _, e in outbox)
    assert any(r.about == "task-5" for r in after.live(Run))
    assert Log(tmp_path / "legacy.db").replay()[BUDGET].job_caps == 30
    log.db.close()


async def test_web_box_counts_live_box_jobs_against_the_shared_limit(
    fakes: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execs = {**EXECUTORS, "judge": judge, "react": react, "publish": publish, "title": title}

    async def start_stub(id: str, effect: Effect, state: State) -> Outcome:
        about, role = effect.data["about"], effect.data["role"]
        if role == JOB:
            h = "local" if state[about].needs.get("host") == "local" else f"bx-{id}"
            ws = {"workspace": f"wj-{id}"} if h != "local" else {}
            return "run.started", effect.data["run"], {"host": h, "stream": f"/s/{id}.jsonl"} | ws
        info = {"host": f"m-{id}", "workspace": f"w-{about}", "stream": f"/s/{id}.jsonl"}
        return "run.started", effect.data["run"], info

    execs["run.start"] = start_stub
    execs["run.follow"] = lambda id, effect, state: asyncio.sleep(3600)  # never ends on its own
    d = Daemon(Log(run.HOME / "web-box-cap.db"), execs)
    d.submit("budget.configured", BUDGET, DEFAULT | {"job_caps": 2})
    d.submit("owner.said", "C1/1.0", {"text": "test", "channel": "C1"})
    await asyncio.sleep(0.05)
    d.submit("task", "ask-2", {"brief": "builder 1", "role": "builder"})
    t1 = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "box job 1", "role": JOB, "needs": {"command": "echo 1", "host": BOX}})
    d.submit("task", "ask-2", {"brief": "box job 2", "role": JOB, "needs": {"command": "echo 2", "host": BOX}})
    await asyncio.sleep(0.05)
    box_runs = [r for r in d.state.live(Run) if r.role == JOB]
    assert len(box_runs) == 2

    claimed = asyncio.Event()
    real_boxed = run.boxed

    async def tracked_boxed(writer: Any, ref: str | None, command: str, repo: str | None = None) -> int:
        claimed.set()
        return await real_boxed(writer, ref, command, repo=repo)

    monkeypatch.setattr(web, "boxed", tracked_boxed)
    monkeypatch.setattr(run, "box_script", lambda command, ref=None, repo=None: command)
    w = web.Web(d)

    class BufWriter:
        def __init__(self) -> None:
            self.buf = b""

        def write(self, data: bytes) -> None:
            self.buf += data

        async def drain(self) -> None:
            pass

        def get_extra_info(self, key: str) -> Any:
            return ("100.64.0.1", 12345)

        def close(self) -> None:
            pass

    async def fake_whois(*args: str) -> str:
        return json.dumps({"Node": {"Name": f"w-{t1}.tail.ts.net"}})

    monkeypatch.setattr(web, "run", fake_whois)

    payload = json.dumps({"command": "echo shared"}).encode()
    req = f"POST /box HTTP/1.1\r\nHost: x\r\nContent-Length: {len(payload)}\r\n\r\n".encode() + payload
    reader = asyncio.StreamReader()
    reader.feed_data(req)
    reader.feed_eof()
    writer = BufWriter()
    box_task = asyncio.create_task(w.handle(reader, writer, local=False))  # type: ignore[arg-type]

    # While 2 box jobs fill job_caps=2, /box must wait and not claim a third box.
    await asyncio.sleep(0.05)
    assert not claimed.is_set() and not box_task.done()

    # Ending one box job wakes /box even if a local job is added (local jobs do not consume box slots).
    d.submit("run.ended", box_runs[0].id, {"outcome": "ok", "result": "done"})
    await asyncio.wait_for(box_task, timeout=5.0)
    assert claimed.is_set() and w.boxes == 0
    assert writer.buf.decode().startswith("HTTP/1.1 200 OK")
    assert "shared\n" in writer.buf.decode()

    # With 1 box job + 1 local job (2 total jobs == job_caps), /box still proceeds because only 1 box is live.
    d.submit("task", "ask-2", {"brief": "local job", "role": JOB, "needs": {"command": "echo l", "host": "local"}})
    await asyncio.sleep(0.05)
    assert len([r for r in d.state.live(Run) if r.role == JOB]) == 2
    r2 = asyncio.StreamReader()
    r2.feed_data(req)
    r2.feed_eof()
    w2 = BufWriter()
    await asyncio.wait_for(w.handle(r2, w2, local=False), timeout=5.0)  # type: ignore[arg-type]
    assert w2.buf.decode().startswith("HTTP/1.1 200 OK") and w.boxes == 0

    for t in list(d.running):
        t.cancel()
    await asyncio.gather(*list(d.running), return_exceptions=True)
    if d.timer:
        d.timer.cancel()
    d.log.db.close()


@pytest.mark.parametrize("seed", range(100))
def test_property_two_pools_never_stalls_or_dangles(seed: int) -> None:
    random, state = Random(seed), State()
    cfg = {
        "ceilings": CEILINGS,
        "meta": 0.15,
        "zone": "America/New_York",
        "caps": 2,
        "job_caps": 3,
    }
    state, _ = reduce(state, Event(1, 1.0, "budget.configured", BUDGET, cfg))
    for step in range(2, 65):
        pool = [*moves(state, random, slack=False), *closed(state), *spending(state, random)]
        live_asks = list(state.live(Ask))
        for a in live_asks[:2]:
            if a.lane:
                pool.append(("task", a.id, {"brief": "j", "role": JOB, "needs": {"command": "echo 1", "host": BOX}}))
                pool.append(
                    ("task", a.id, {"brief": "jl", "role": JOB, "needs": {"command": "echo 1", "host": "local"}})
                )
        if step % 15 == 0:
            re = cfg | {"caps": random.choice([1, 2, 3]), "job_caps": random.choice([2, 3])}
            pool.append(("budget.configured", BUDGET, re))
        kind, subject, data = random.choice(pool)
        state, _ = reduce(state, Event(step, float(step), kind, subject, data))
        assert dangling(state) == [], (seed, step, kind, dangling(state))
        assert stalled(state) == [], (seed, step, kind, stalled(state))
