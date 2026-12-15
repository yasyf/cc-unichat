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

from cc_unichat import changes, cli, hosts, pages, run, web
from cc_unichat.changes import REPOS, Repo
from cc_unichat.daemon import Daemon
from cc_unichat.effects import EXECUTORS, Outcome
from cc_unichat.hosts import BOX, JOB, LOCAL, META, lane_caps, local
from cc_unichat.log import Log
from cc_unichat.model import OWNER, Ask, Effect, Event, Run, State, Task, Wait, until
from cc_unichat.reduce import reduce, schedule
from cc_unichat.sim.grade import dangling, stalled
from cc_unichat.spend import BUDGET, DEFAULT
from tests.test_reduce import SAID, Story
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
    expected = {"task": story.state[job_runs[0]].about, "run": job_runs[0], "outcome": "ok"}
    assert expected in after_proj["returns"]
    assert after_proj["caps"]["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert after_proj["caps"]["jobs"] == {"in_use": 30, "cap": 30, "scope": "shared"}


def test_a_box_job_reports_to_its_lane_only_once_the_run_that_follows_it_has_ended() -> None:
    story = two_pool_story(job_caps=2)
    effs = story("task", "ask-2", brief="build", role="builder")
    builder = next(e.data["run"] for e in effs if e.kind == "run.start" and e.data["role"] == "builder")
    story("run.ended", "run-3", outcome="ok")
    box = {"command": "make", "host": BOX, "follow": builder}
    jobs = [
        next(e.data["run"] for e in story("task", "ask-2", brief=b, role=JOB, needs=box) if e.kind == "run.start")
        for b in ("box 1", "box 2")
    ]

    story("run.ended", jobs[0], outcome="ok", result="read by the run that follows it")
    assert story.state.seq not in story.state["lane-a"].pending + story.state["lane-a"].held

    story("run.ended", builder, outcome="stopped", result="stopped: superseded")
    story("run.ended", jobs[1], outcome="ok", result="nobody follows it now")
    assert story.state.seq in story.state["lane-a"].pending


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
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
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
    baked = init_bare_repo(remotes, "acme/app", {"main": {"who.txt": "app-main"}, "spike/a": {"who.txt": "spike"}})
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
        env=env,
        capture_output=True,
        text=True,
    )
    assert old.returncode == 128

    # With --repo yasyf/cc-unichat, box_script starts a clone at $HOME/box/cc-unichat and fetches the ref.
    fixed = subprocess.run(
        ["bash", "-lc", run.box_script("cat who.txt", ref="ci/cut-actions-minutes", repo="yasyf/cc-unichat")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert fixed.returncode == 0 and fixed.stdout.strip() == "cut"
    assert (home / "box/cc-unichat/.git").is_dir()

    # With --repo acme/app (even mixed case), box_script reuses ~/app without duplicating a clone.
    reused = subprocess.run(
        ["bash", "-lc", run.box_script("cat who.txt", ref="spike/a", repo="ACME/app")],
        env=env,
        capture_output=True,
        text=True,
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
        "needs": {"command": 'cat v.txt; echo " $CCU_RUN"', "ref": "feat", "host": "local"},
    }
    d.submit("task", "ask-2", loc_data)
    await settle(d)
    loc_task = next(t for t in d.state.of(Task) if t.role == JOB and t.brief == "local feat")
    loc_run = next(r for r in d.state.of(Run) if r.about == loc_task.id)
    assert loc_task.outcome == "ok" and loc_run.host == "local" and (loc_run.result or "").split() == ["v2", loc_run.id]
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


async def test_web_box_runs_as_a_follow_job_that_a_dropped_reply_picks_up_from_its_next_line(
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
    d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 1})
    d.submit("owner.said", "C1/1.0", {"text": "test", "channel": "C1"})
    await settle(d)
    d.submit("task", "ask-2", {"brief": "builder 1", "role": "builder", "repo": "yasyf/cc-unichat"})
    t1 = f"task-{d.state.seq}"
    d.submit("task", "ask-2", {"brief": "builder 2", "role": "builder", "repo": "yasyf/cc-unichat"})
    t2 = f"task-{d.state.seq}"
    d.submit("run.ended", "run-3", {"outcome": "ok"})
    await settle(d)
    lane = d.state["lane-a"]
    seen_repos: list[str | None] = []

    def fake_box_script(command: str, ref: str | None = None, repo: str | None = None) -> str:
        seen_repos.append(repo)
        return command

    monkeypatch.setattr(run, "box_script", fake_box_script)
    w = web.Web(d)

    async def fake_whois(*args: str) -> str:
        return json.dumps({"Node": {"Name": f"w-{t1}.tail.ts.net"}})

    monkeypatch.setattr(web, "run", fake_whois)

    def post_box(body: dict[str, Any], writer: BufWriter) -> asyncio.Task[None]:
        payload = json.dumps(body).encode()
        req = f"POST /box HTTP/1.1\r\nHost: x\r\nContent-Length: {len(payload)}\r\n\r\n".encode() + payload
        reader = asyncio.StreamReader()
        reader.feed_data(req)
        reader.feed_eof()
        return asyncio.create_task(w.handle(reader, writer, local=False))  # type: ignore[arg-type]

    # A box caller that reaches a daemon still starting is held until it is ready, not refused.
    d.ready = False
    held = post_box({"ref": "--upload-pack=id", "command": "echo hi"}, bad := BufWriter())
    await asyncio.sleep(0.05)
    assert not held.done() and bad.buf == b""
    d.ready = True
    d.submit("host.woke", "host", {})  # the first event once ready
    await asyncio.wait_for(held, timeout=5.0)

    # A dash-prefixed ref is refused before reaching git.
    assert bad.buf.startswith(b"HTTP/1.1 403") and b"invalid --ref" in bad.buf and seen_repos == []

    # The box runs as a job: it takes no agent slot, inherits the caller's repo, and streams its lines.
    first = BufWriter()
    dropped = post_box({"ref": "ci/cut", "command": "echo line1; sleep 1; echo line2; exit 3"}, first)
    while b"line1\n" not in first.buf:
        await asyncio.sleep(0.02)
    dropped.cancel()  # the reply drops mid-run, as a daemon restart or a lost connection drops it
    head, _, body = first.buf.decode().partition("\r\n\r\n")
    assert head.startswith("HTTP/1.1 200 OK") and body.startswith("ccu box: following task-")
    task = body.split()[3]
    assert d.state[task].role == JOB and d.state[task].needs["follow"] and d.state[task].needs["ref"] == "ci/cut"
    assert seen_repos == ["yasyf/cc-unichat"] and t2 not in started_agents

    # Following again from the line it had resumes there and ends with the command's status.
    again = BufWriter()
    await asyncio.wait_for(post_box({"task": task, "lines": 1}, again), timeout=10.0)
    assert again.buf.decode().endswith(f"ccu box: following {task}\nline2\nexit 3\n")
    await settle(d)
    assert d.state[task].outcome == "failed" and d.state["lane-a"].pending == lane.pending
    assert "destroy w-1" in (fakes / "cc-remote").read_text()

    # A finished job reads back whole, and another lane's task is not this run's to follow.
    await post_box({"task": task, "lines": 0}, whole := BufWriter())
    assert whole.buf.decode().endswith("\nline1\nline2\nexit 3\n")
    await post_box({"task": t2, "lines": 0}, other := BufWriter())
    assert other.buf.startswith(b"HTTP/1.1 403")
    d.log.db.close()


async def test_cli_job_and_daemon_refusals(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sent: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(cli, "send", lambda kind, subject, **data: sent.append((kind, subject, data)))

    res1 = CliRunner().invoke(
        cli.main,
        [
            "job",
            "ask-2",
            "--repo",
            "yasyf/cc-unichat",
            "--ref",
            "ci/cut-actions-minutes",
            "--host",
            "box",
            "--title",
            "Run tests",
            "--",
            "uv",
            "run",
            "pytest",
            "-q",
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
                "needs": {"command": "uv run pytest -q", "host": BOX, "ref": "ci/cut-actions-minutes"},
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


async def test_abbreviated_ref_refused_before_yielding_while_full_sha_and_named_refs_pass(tmp_path: Path) -> None:
    d = Daemon(Log(tmp_path / "short_ref.db"), {})
    d.submit("budget.configured", BUDGET, DEFAULT)
    d.submit("owner.said", "C1/1.0", {"text": "go", "channel": "C1"})
    d.submit("judge.answered", "ask-2", {"question": "route", "lane": "lane-a", "channel": "C1"})
    d.submit("task", "ask-2", {"brief": "work", "role": "builder", "repo": "yasyf/cc-unichat"})
    t_work = f"task-{d.state.seq}"
    b_run = next(r.id for r in d.state.live(Run) if r.role == "builder")
    seq_before = d.state.seq

    def submit_job(ref: str) -> dict[str, Any]:
        needs = {"command": "pytest", "host": BOX, "ref": ref, "yield": True}
        data = {"run": b_run, "role": JOB, "brief": "j", "needs": needs}
        return d.answer({"kind": "task", "subject": "ask-2", "data": data}, local=False)

    refused = submit_job("dacc8531")["refused"]
    assert "40-char" in refused and "git rev-parse dacc8531" in refused and "refs/heads/dacc8531" in refused
    assert d.state.seq == seq_before and d.state[t_work].after == () and "yielded_run" not in d.state[t_work].needs

    for short in ("107ce88", "0517121", "DACC8531", "a" * 39):
        assert hosts.valid_work(JOB, {"command": "pytest", "host": BOX, "ref": short})
    for named in ("main", "HEAD", "ci/cut-actions-minutes", "v1.2.3", "refs/heads/dacc8531", "decade"):
        assert hosts.valid_work(JOB, {"command": "pytest", "host": BOX, "ref": named}) == []

    full_sha = "dacc8531" + "0" * 32
    ok = submit_job(full_sha)
    assert "seq" in ok and f"task-{ok['seq']}" in d.state[t_work].after and d.state[t_work].needs["yielded_run"] == b_run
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
    builder_prompt = run.command("builder", None, False)[1].decode()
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
    d.submit("budget.configured", BUDGET, DEFAULT | {"caps": 3})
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
    assert {"task": op1.id, "run": op1_run.id, "outcome": "ok"} in lane_returns
    assert {"task": op2.id, "run": op2_run.id, "outcome": "ok"} in lane_returns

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
    assert st.defects == {}

    # Install restart setting job_caps = 30 refills task-5 and round-trips through saved state.
    after, outbox = log.append(st, 10.0, "budget.configured", BUDGET, DEFAULT | {"caps": 2, "job_caps": 30})
    assert after[BUDGET].job_caps == 30
    assert any(e.kind == "run.start" and e.data["about"] == "task-5" for _, e in outbox)
    assert any(r.about == "task-5" for r in after.live(Run))
    assert Log(tmp_path / "legacy.db").replay()[BUDGET].job_caps == 30
    log.db.close()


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


def test_research_only_twelve_ready_cap_ten_starts_ten_and_refills_same_turn() -> None:
    story = two_pool_story(caps=10, job_caps=30)

    runs: list[str] = []
    tasks: list[str] = []
    for i in range(12):
        effs = story("task", "ask-2", brief=f"research {i}", role="research")
        tasks.append(f"task-{story.state.seq}")
        started = [e.data["run"] for e in effs if e.kind == "run.start" and e.data["role"] == "research"]
        if i < 10:
            assert len(started) == 1
            runs.append(started[0])
        else:
            assert started == []
    story("run.ended", "run-3", outcome="ok")
    assert story.state["lane-a"].run is None

    assert len(runs) == 10
    assert story.state[tasks[10]].wait == until(*runs)
    assert story.state[tasks[11]].wait == until(*runs)
    proj = run.projection(story.state, "lane-a")
    assert proj["caps"] == {
        "agents": {"in_use": 10, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": 30, "scope": "shared"},
        "local": {"in_use": 10, "cap": LOCAL, "scope": "machine"},
    }
    busy = {t["id"]: t["slots_all_busy"] for t in proj["tasks"] if "slots_all_busy" in t}
    assert busy == {tasks[10]: 10, tasks[11]: 10}
    assert pages.task_info(story.state, story.state[tasks[10]], ()) == (
        "held",
        "Waiting for an agent slot, all 10 in use",
        None,
        [],
    )
    view_tasks = web.project(story.state, 1.0)["tasks"]
    assert view_tasks[tasks[10]]["status"] == "held"
    assert view_tasks[tasks[10]]["reason"] == "Waiting for an agent slot, all 10 in use"

    done_effs = story("run.ended", runs[0], outcome="ok", result="findings 0")
    started_on_end = [(e.data["role"], e.data["about"]) for e in done_effs if e.kind == "run.start"]
    assert ("research", tasks[10]) in started_on_end
    assert ("owner", "lane-a") in started_on_end
    assert ("research", tasks[11]) not in started_on_end
    refilled_run = next(e.data["run"] for e in done_effs if e.kind == "run.start" and e.data["about"] == tasks[10])
    assert story.state[refilled_run].held is None
    assert story.state[tasks[11]].wait == until(*runs[1:], refilled_run)
    after_proj = run.projection(story.state, "lane-a")
    assert after_proj["caps"] == {
        "agents": {"in_use": 10, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": 30, "scope": "shared"},
        "local": {"in_use": 11, "cap": LOCAL, "scope": "machine"},
    }
    assert dangling(story.state) == [] and stalled(story.state) == []


@pytest.mark.parametrize(
    "roles",
    [
        ["builder"] * 6 + ["research"] * 6,
        ["research"] * 6 + ["builder"] * 6,
    ],
)
def test_mixed_six_builder_and_six_research_never_exceed_ten(roles: list[str]) -> None:
    story = two_pool_story(caps=10, job_caps=30)
    tasks: list[str] = []
    started_runs: list[tuple[str, str]] = []
    for i, role in enumerate(roles):
        effs = story("task", "ask-2", brief=f"{role} {i}", role=role)
        tid = f"task-{story.state.seq}"
        tasks.append(tid)
        started = [e.data["run"] for e in effs if e.kind == "run.start" and e.data["about"] == tid]
        if i < 10:
            assert len(started) == 1
            started_runs.append((role, started[0]))
        else:
            assert started == []
        active = [r for r in story.state.live(Run) if r.held is None and r.role not in ("owner", "side", "judge")]
        assert len(active) <= 10
        assert lane_caps(story.state, story.state["lane-a"])["agents"]["in_use"] == len(active)

    proj = run.projection(story.state, "lane-a")
    assert proj["caps"]["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    busy = {t["id"]: t["slots_all_busy"] for t in proj["tasks"] if "slots_all_busy" in t}
    assert busy == {tasks[10]: 10, tasks[11]: 10}
    for tid in (tasks[10], tasks[11]):
        assert pages.task_info(story.state, story.state[tid], ()) == (
            "held",
            "Waiting for an agent slot, all 10 in use",
            None,
            [],
        )

    done_effs = story("run.ended", started_runs[0][1], outcome="ok", result="done 0")
    started_on_end = [(e.data["role"], e.data["about"]) for e in done_effs if e.kind == "run.start"]
    assert (roles[10], tasks[10]) in started_on_end
    assert (roles[11], tasks[11]) not in started_on_end
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_two_lanes_respect_machine_local_cap_and_separate_local_vs_agent_display() -> None:
    story = two_pool_story(caps=10, job_caps=30)
    story("owner.said", "C2/1.0", text="lane b work", channel="C2")
    ask_b = f"ask-{story.state.seq}"
    story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")

    # 2 active owner runs + 6 research on lane-a + 4 research on lane-b fill machine LOCAL (12)
    # while both lanes stay below their per-lane agent cap of 10.
    runs_a: list[str] = []
    for i in range(6):
        effs = story("task", "ask-2", brief=f"a research {i}", role="research")
        runs_a.append(next(e.data["run"] for e in effs if e.kind == "run.start"))

    runs_b: list[str] = []
    held_b: list[tuple[str, str]] = []
    for i in range(6):
        effs = story("task", ask_b, brief=f"b research {i}", role="research")
        tid = f"task-{story.state.seq}"
        rid = f"run-{story.state.seq}"
        if i < LOCAL - 8:
            assert any(e.kind == "run.start" and e.data["run"] == rid for e in effs)
            assert story.state[rid].held is None
            runs_b.append(rid)
        else:
            assert not any(e.kind == "run.start" for e in effs)
            assert story.state[rid].held is not None
            held_b.append((tid, rid))

    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    assert lane_caps(story.state, story.state["lane-a"]) == {
        "agents": {"in_use": 6, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": 30, "scope": "shared"},
        "local": {"in_use": LOCAL, "cap": LOCAL, "scope": "machine"},
    }
    assert lane_caps(story.state, story.state["lane-b"]) == {
        "agents": {"in_use": 4, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": 30, "scope": "shared"},
        "local": {"in_use": LOCAL, "cap": LOCAL, "scope": "machine"},
    }
    t_b5, r_b5 = held_b[0]
    assert pages.run_status(story.state, story.state[r_b5]) == (
        "held",
        "Waiting for a local slot",
        "Waiting for a local slot",
    )
    assert pages.task_info(story.state, story.state[t_b5], [story.state[r_b5]]) == (
        "held",
        "Waiting for a local slot",
        None,
        [],
    )
    web_runs = {r["id"]: r for r in web.project(story.state, 1.0)["runs"]}
    assert (web_runs[r_b5]["status"], web_runs[r_b5]["held"], web_runs[r_b5]["live"]) == (
        "held",
        "Waiting for a local slot",
        False,
    )

    # Remote builders on lane-b do not need local slots and can fill the remaining 6 lane-b agent slots.
    builders_b: list[str] = []
    for i in range(6):
        effs = story("task", ask_b, brief=f"b builder {i}", role="builder")
        builders_b.append(next(e.data["run"] for e in effs if e.kind == "run.start"))
    assert lane_caps(story.state, story.state["lane-b"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}

    # Freeing one local slot on lane-a must NOT let held r_b5 exceed lane-b's 10-agent cap;
    # its hold transitions cleanly from local slot to agent slot.
    end_a = story("run.ended", runs_a[0], outcome="ok")
    assert not any(e.kind == "run.start" and e.data["run"] == r_b5 for e in end_a)
    assert story.state[r_b5].held is not None
    assert pages.run_status(story.state, story.state[r_b5]) == (
        "held",
        "Waiting for an agent slot",
        "Waiting for an agent slot",
    )

    # Freeing a builder slot on lane-b releases r_b5 without exceeding either cap.
    end_b = story("run.ended", builders_b[0], outcome="ok")
    assert any(e.kind == "run.start" and e.data["run"] == r_b5 for e in end_b)
    assert story.state[r_b5].held is None
    assert lane_caps(story.state, story.state["lane-b"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert len([r for r in story.state.live(Run) if r.held is None and local(r)]) == LOCAL
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_saturated_lane_still_answers_owner_and_side_and_excludes_judge() -> None:
    story = two_pool_story(caps=10, job_caps=30)
    story("owner.said", "C2/1.0", text="other lane", channel="C2")
    ask_b = f"ask-{story.state.seq}"
    story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")

    for i in range(10):
        story("task", "ask-2", brief=f"a {i}", role="research")
    story("run.ended", "run-3", outcome="ok")
    assert story.state["lane-a"].run is None
    for i in range(LOCAL - 10):
        story("task", ask_b, brief=f"b {i}", role="research")
    story("run.ended", story.state["lane-b"].run, outcome="ok")
    assert story.state["lane-b"].run is None
    assert lane_caps(story.state, story.state["lane-a"]) == {
        "agents": {"in_use": 10, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 0, "cap": 30, "scope": "shared"},
        "local": {"in_use": LOCAL, "cap": LOCAL, "scope": "machine"},
    }

    # Owner message wakes lane-a immediately despite saturated lane agent cap and machine local cap.
    said1 = story("owner.said", "C1/2.0", text="status?", channel="C1")
    assert any(e.kind == "judge" and e.data["question"] == "route" for e in said1)
    ask_owner1 = f"ask-{story.state.seq}"
    routed1 = story("judge.answered", ask_owner1, question="route", lane="lane-a", channel="C1")
    owner_run = next(e.data["run"] for e in routed1 if e.kind == "run.start" and e.data["role"] == "owner")
    assert story.state[owner_run].held is None
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}

    # Second owner message while owner run is live starts a side run immediately without touching agent slots.
    story("owner.said", "C1/3.0", text="also check this", channel="C1")
    ask_owner2 = f"ask-{story.state.seq}"
    routed2 = story("judge.answered", ask_owner2, question="route", lane="lane-a", channel="C1")
    side_run = next(e.data["run"] for e in routed2 if e.kind == "run.start" and e.data["role"] == "side")
    assert story.state[side_run].held is None
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}

    # Judge calls remain unblocked and uncounted.
    said_post = story("say", "ask-2", doc=SAID)
    assert any(e.kind == "judge" for e in said_post)
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 10, "cap": 10, "scope": "lane"}
    assert dangling(story.state) == [] and stalled(story.state) == []


def test_jobs_do_not_consume_agent_slots_and_local_jobs_need_both_job_and_machine_capacity() -> None:
    # Part A: box and local jobs never consume lane agent slots; queued jobs report job slots.
    story = two_pool_story(caps=10, job_caps=2)
    eff_box = story("task", "ask-2", brief="box job", role=JOB, needs={"command": "echo b", "host": BOX})
    eff_loc = story("task", "ask-2", brief="local job", role=JOB, needs={"command": "echo l", "host": "local"})
    story("run.ended", "run-3", outcome="ok")
    assert story.state["lane-a"].run is None
    assert any(e.kind == "run.start" and e.data["role"] == JOB for e in eff_box)
    assert any(e.kind == "run.start" and e.data["role"] == JOB for e in eff_loc)
    assert lane_caps(story.state, story.state["lane-a"]) == {
        "agents": {"in_use": 0, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 2, "cap": 2, "scope": "shared"},
        "local": {"in_use": 1, "cap": LOCAL, "scope": "machine"},
    }

    for i in range(10):
        effs = story("task", "ask-2", brief=f"research {i}", role="research")
        assert any(e.kind == "run.start" and e.data["role"] == "research" for e in effs)
    assert lane_caps(story.state, story.state["lane-a"]) == {
        "agents": {"in_use": 10, "cap": 10, "scope": "lane"},
        "jobs": {"in_use": 2, "cap": 2, "scope": "shared"},
        "local": {"in_use": 11, "cap": LOCAL, "scope": "machine"},
    }

    # 3rd job (local) queues against the 2 shared jobs even with a free local slot, and displays job slot wait.
    eff_qjob = story("task", "ask-2", brief="queued local job", role=JOB, needs={"command": "echo q", "host": "local"})
    qjob_id = f"task-{story.state.seq}"
    assert not any(e.kind == "run.start" for e in eff_qjob)
    assert pages.task_info(story.state, story.state[qjob_id], ()) == (
        "held",
        "Waiting for a job slot, all 2 in use",
        None,
        [],
    )
    proj = run.projection(story.state, "lane-a")
    assert {t["id"]: t["slots_all_busy"] for t in proj["tasks"] if "slots_all_busy" in t} == {qjob_id: 2}
    assert dangling(story.state) == [] and stalled(story.state) == []

    # Part B: local job held on machine local cap releases only once BOTH local and job capacity are available.
    dual = two_pool_story(caps=10, job_caps=2)
    dual("owner.said", "C2/1.0", text="lane b", channel="C2")
    ask_b = f"ask-{dual.state.seq}"
    dual("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")

    # 2 active owner runs + 5 research on lane-a + 5 research on lane-b fill machine LOCAL (12).
    a_runs = [
        next(e.data["run"] for e in dual("task", "ask-2", brief=f"a {i}", role="research") if e.kind == "run.start")
        for i in range(5)
    ]
    b_runs = [
        next(e.data["run"] for e in dual("task", ask_b, brief=f"b {i}", role="research") if e.kind == "run.start")
        for i in range(LOCAL - 7)
    ]
    assert len(a_runs) + len(b_runs) + 2 == LOCAL

    eff_lj = dual("task", "ask-2", brief="local spike", role=JOB, needs={"command": "echo s", "host": "local"})
    lj_run = f"run-{dual.state.seq}"
    assert not any(e.kind == "run.start" for e in eff_lj)
    assert dual.state[lj_run].held is not None
    assert lane_caps(dual.state, dual.state["lane-a"])["jobs"] == {"in_use": 0, "cap": 2, "scope": "shared"}
    assert pages.run_status(dual.state, dual.state[lj_run]) == (
        "held",
        "Waiting for a local slot",
        "Waiting for a local slot",
    )

    # Box jobs still fill the 2 shared job slots while the local job waits on machine local capacity.
    box_runs = [
        next(
            e.data["run"]
            for e in dual("task", "ask-2", brief=f"box {i}", role=JOB, needs={"command": f"echo {i}", "host": BOX})
            if e.kind == "run.start"
        )
        for i in range(2)
    ]
    assert lane_caps(dual.state, dual.state["lane-a"])["jobs"] == {"in_use": 2, "cap": 2, "scope": "shared"}

    # Freeing a local slot while job_caps is full keeps the local job held, now waiting on a job slot.
    freed_local = dual("run.ended", b_runs[0], outcome="ok")
    assert not any(e.kind == "run.start" and e.data["run"] == lj_run for e in freed_local)
    assert dual.state[lj_run].held is not None
    assert pages.run_status(dual.state, dual.state[lj_run]) == (
        "held",
        "Waiting for a job slot",
        "Waiting for a job slot",
    )

    # Freeing one box job satisfies both job and machine capacity, admitting the local job.
    freed_job = dual("run.ended", box_runs[0], outcome="ok")
    assert any(e.kind == "run.start" and e.data["run"] == lj_run for e in freed_job)
    assert dual.state[lj_run].held is None
    assert lane_caps(dual.state, dual.state["lane-a"])["jobs"] == {"in_use": 2, "cap": 2, "scope": "shared"}
    assert len([r for r in dual.state.live(Run) if r.held is None and local(r)]) == LOCAL
    assert dangling(dual.state) == [] and stalled(dual.state) == []


async def test_run_start_rechecks_lane_agent_cap_for_local_research_and_dual_caps_for_local_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run, "HOME", tmp_path)
    story = two_pool_story(caps=2, job_caps=2)
    eff_r1 = story("task", "ask-2", brief="r1", role="research")
    start_r1 = next(e for e in eff_r1 if e.kind == "run.start")
    story("task", "ask-2", brief="b1", role="builder")

    # Lowering lane cap to 1 after r1 was admitted causes run.start to hold r1 against the lane agent cap.
    story("budget.configured", BUDGET, **(DEFAULT | {"caps": 1, "job_caps": 2}))
    outcome = await run.start("10.0", start_r1, story.state)
    assert outcome == ("run.held", start_r1.data["run"], dict(start_r1.data))
    story(outcome[0], outcome[1], **outcome[2])
    assert story.state[start_r1.data["run"]].held == start_r1.data
    assert pages.run_status(story.state, story.state[start_r1.data["run"]]) == (
        "held",
        "Waiting for an agent slot",
        "Waiting for an agent slot",
    )

    # Local job admitted before job_caps drops is held at start time too.
    eff_j1 = story("task", "ask-2", brief="j1", role=JOB, needs={"command": "echo 1", "host": "local"})
    start_j1 = next(e for e in eff_j1 if e.kind == "run.start")
    story("task", "ask-2", brief="j2", role=JOB, needs={"command": "echo 2", "host": BOX})
    story("budget.configured", BUDGET, **(DEFAULT | {"caps": 1, "job_caps": 1}))
    j_outcome = await run.start("11.0", start_j1, story.state)
    assert j_outcome == ("run.held", start_j1.data["run"], dict(start_j1.data))
    story(j_outcome[0], j_outcome[1], **j_outcome[2])
    assert pages.run_status(story.state, story.state[start_j1.data["run"]]) == (
        "held",
        "Waiting for a job slot",
        "Waiting for a job slot",
    )

    # Local job admitted before machine LOCAL fills is held at start time against LOCAL.
    loc_story = two_pool_story(caps=10, job_caps=5)
    loc_story("owner.said", "C2/1.0", text="lane b", channel="C2")
    ask_b = f"ask-{loc_story.state.seq}"
    loc_story("judge.answered", ask_b, question="route", lane="lane-b", channel="C2")
    eff_lj = loc_story("task", "ask-2", brief="lj", role=JOB, needs={"command": "echo 1", "host": "local"})
    start_lj = next(e for e in eff_lj if e.kind == "run.start")
    for i in range(5):
        loc_story("task", "ask-2", brief=f"a {i}", role="research")
    for i in range(LOCAL - 8):
        loc_story("task", ask_b, brief=f"b {i}", role="research")
    # Add one more active local run (an owner on lane-c) so 12 OTHER local runs exist besides start_lj.
    loc_story("owner.said", "C3/1.0", text="lane c", channel="C3")
    loc_story("judge.answered", f"ask-{loc_story.state.seq}", question="route", lane="lane-c", channel="C3")
    loc_story("owner.said", "C4/1.0", text="lane d", channel="C4")
    loc_story("judge.answered", f"ask-{loc_story.state.seq}", question="route", lane="lane-d", channel="C4")
    loc_outcome = await run.start("12.0", start_lj, loc_story.state)
    assert loc_outcome == ("run.held", start_lj.data["run"], dict(start_lj.data))
    loc_story(loc_outcome[0], loc_outcome[1], **loc_outcome[2])
    assert pages.run_status(loc_story.state, loc_story.state[start_lj.data["run"]]) == (
        "held",
        "Waiting for a local slot",
        "Waiting for a local slot",
    )


@pytest.mark.parametrize("role", ["operator", "builder", "research"])
def test_held_judge_advice_run_does_not_block_capacity_wait_refill_or_refresh(role: str) -> None:
    story = two_pool_story(caps=1, ceilings={"0": 0.4, "1": 0.3, "2": 0.05})
    story("lane.configured", "lane-a", context="o/docs:context/p")
    eff_r1 = story("task", "ask-2", brief="first", role="builder")
    r1 = next(e.data["run"] for e in eff_r1 if e.kind == "run.start" and e.data["role"] == "builder")
    story("run.alive", r1, dollars=0.05)

    eff_t2 = story("task", "ask-2", brief="second", role=role)
    t2 = f"task-{story.state.seq}"
    assert not any(e.kind == "run.start" and e.data["about"] == t2 for e in eff_t2)
    assert story.state[t2].wait == until(r1)
    held_judges = [r for r in story.state.live(Run) if r.about == t2 and r.role == "judge" and r.held is not None]
    assert len(held_judges) == 1

    story("run.ended", r1, outcome="ok")
    assert dangling(story.state) == [] and stalled(story.state) == []
    worker_runs = [r for r in story.state.live(Run) if r.about == t2 and r.role == role]
    assert len(worker_runs) == 1
    assert story.state[t2].wait == until(worker_runs[0].id)
    assert worker_runs[0].held is not None and worker_runs[0].wait == until(BUDGET)

    released = story("budget.configured", BUDGET, **(DEFAULT | {"caps": 1, "ceilings": {"0": 0.4, "1": 0.3, "2": 1.0}}))
    assert any(e.kind == "run.start" and e.data["run"] == worker_runs[0].id for e in released)
    assert story.state[worker_runs[0].id].held is None
    assert lane_caps(story.state, story.state["lane-a"])["agents"] == {"in_use": 1, "cap": 1, "scope": "lane"}
    assert dangling(story.state) == [] and stalled(story.state) == []

    ref = two_pool_story(caps=3, ceilings={"0": 0.4, "1": 0.3, "2": 0.05})
    ref("lane.configured", "lane-a", context="o/docs:context/p")
    runs = [
        next(e.data["run"] for e in ref("task", "ask-2", brief=f"b{i}", role="builder") if e.kind == "run.start")
        for i in range(3)
    ]
    ref("run.alive", runs[0], dollars=0.05)
    ref("budget.configured", BUDGET, **(DEFAULT | {"caps": 2, "ceilings": {"0": 0.4, "1": 0.3, "2": 0.05}}))
    ref("task", "ask-2", brief="queued", role=role)
    t_q = f"task-{ref.state.seq}"
    assert ref.state[t_q].wait == until(*runs)
    assert any(r.about == t_q and r.role == "judge" and r.held is not None for r in ref.state.live(Run))

    ref("run.ended", runs[0], outcome="ok")
    assert ref.state[t_q].wait == until(*runs[1:])
    assert dangling(ref.state) == [] and stalled(ref.state) == []

    retry = two_pool_story(caps=2, ceilings={"0": 0.4, "1": 0.3, "2": 0.05})
    retry("lane.configured", "lane-a", context="o/docs:context/p")
    retry("run.alive", "run-3", dollars=0.05)
    retry("task", "ask-2", brief="flaky", role=role)
    t_flaky = f"task-{retry.state.seq}"
    assert any(r.about == t_flaky and r.role == "judge" and r.held is not None for r in retry.state.live(Run))
    first_run = next(r.id for r in retry.state.live(Run) if r.about == t_flaky and r.role == role)
    retry("run.ended", first_run, outcome="lost")
    retries = [r for r in retry.state.live(Run) if r.about == t_flaky and r.role == role]
    assert len(retries) == 1 and retries[0].id != first_run
    assert retry.state[t_flaky].wait == until(retries[0].id)
    assert dangling(retry.state) == [] and stalled(retry.state) == []


def test_schedule_computes_live_occupancy_once_across_capped_mixed_lanes_and_multiple_launches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    story = two_pool_story(
        caps={"0": 3, "1": 3, "2": 3},
        job_caps=4,
        repo_caps={"org/tight": {"agents": 1, "jobs": 2}, "org/zero": {"agents": 0, "jobs": 0}},
    )
    for lid, ch, ctx in (
        ("lane-b", "C2", None),
        ("lane-tight", "C3", "org/tight:ctx"),
        ("lane-zero", "C4", "org/zero:ctx"),
        ("lane-stop", "C5", None),
    ):
        story("lane.configured", lid, channel=ch, **({"context": ctx} if ctx else {}))
    asks = {"lane-a": "ask-2"}
    for lid in ("lane-b", "lane-tight", "lane-zero", "lane-stop", META):
        story("lane.asked", lid, text=f"work {lid}")
        asks[lid] = f"ask-{story.state.seq}"
    for r in [r.id for r in story.state.live(Run) if r.role == "owner"]:
        story("run.ended", r, outcome="ok")
    story("lane.stopped", "lane-stop", why="done")

    def mk(tid: str, lane: str, **kw: Any) -> Task:
        return Task(id=tid, wait=kw.pop("wait", OWNER), ask=asks[lane], lane=lane, brief=tid, **kw)

    job = {"command": "true", "host": BOX}
    base = story.state.put(
        mk("task-50", "lane-a", wait=None, outcome="stopped"),
        Run(id="run-50", wait=Wait(deadline=9999.0), role="builder", about="task-50", lane="lane-a"),
        mk("task-60.w0", "lane-a", wait=until("run-60"), needs={"node": "work", "pool_limit": 2}),
        Run(id="run-60", wait=Wait(deadline=9999.0), role="builder", about="task-60.w0", lane="lane-a"),
        mk("task-61", "lane-b", wait=until("run-61")),
        Run(id="run-61", wait=until(BUDGET), role="builder", about="task-61", lane="lane-b", held={"run": "run-61"}),
        mk("task-70.c0", "lane-b", wait=until("run-70"), role=JOB, needs=job | {"node": "check", "pool_limit": 1}),
        Run(id="run-70", wait=Wait(deadline=9999.0), role=JOB, about="task-70.c0", lane="lane-b"),
        mk("task-80", "lane-a", wait=None, outcome="ok"),
        mk("task-81", "lane-a", wait=None, outcome="failed"),
        mk("task-60.w1", "lane-a", priority=5, needs={"node": "work", "pool_limit": 2}),
        mk("task-60.w2", "lane-a", priority=4, needs={"node": "work", "pool_limit": 2}),
        mk("task-101", "lane-a", priority=3),
        mk("task-102", "lane-a", after=("task-81",)),
        mk("task-105", "lane-a", after=("task-80",)),
        mk("task-62.w1", "lane-b", priority=10, needs={"node": "work", "pool_limit": 1}),
        mk("task-62.w2", "lane-b", priority=9, needs={"node": "work", "pool_limit": 1}),
        mk("task-110", "lane-b", priority=8, needs={"pool_limit": 2}),
        mk("task-111", "lane-b", priority=7),
        mk("task-112", "lane-b", priority=6),
        mk("task-120", "lane-tight", priority=5),
        mk("task-121", "lane-tight", priority=4),
        mk("task-125", "lane-zero"),
        mk("task-128", "lane-stop"),
        mk("task-130", META, priority=100),
        mk("task-70.c1", "lane-b", role=JOB, priority=20, needs=job | {"node": "check", "pool_limit": 1}),
        mk("task-140", "lane-tight", role=JOB, priority=15, needs=job),
        mk("task-141", "lane-tight", role=JOB, priority=14, needs=job),
        mk("task-142", "lane-a", role=JOB, priority=13, needs={"command": "true", "host": "local"}),
        mk("task-143", "lane-b", role=JOB, priority=12, needs=job),
        mk("task-144", "lane-b", role=JOB, priority=11, needs=job),
        mk("task-200", "lane-b", priority=20),
        *(mk(f"task-{300 + i}", "lane-a") for i in range(40)),
    )

    occ_calls = 0
    real_occ = hosts.occupancy

    def counted_occ(*args: Any, **kw: Any) -> Any:
        nonlocal occ_calls
        occ_calls += 1
        return real_occ(*args, **kw)

    monkeypatch.setattr(hosts, "occupancy", counted_occ)
    ns, effs = schedule(base, Event(200, 200.0, "task.updated", "task-200", {}))

    assert occ_calls == 1
    assert [
        (e.data["role"], e.data["about"], e.data["lane"], e.data["run"]) for e in effs if e.kind == "run.start"
    ] == [
        ("builder", "task-105", "lane-a", "run-200-task-105"),
        ("builder", "task-200", "lane-b", "run-200"),
        (JOB, "task-140", "lane-tight", "run-200-task-140"),
        (JOB, "task-142", "lane-a", "run-200-task-142"),
        (JOB, "task-143", "lane-b", "run-200-task-143"),
        ("builder", "task-62.w1", "lane-b", "run-200-task-62.w1"),
        ("builder", "task-111", "lane-b", "run-200-task-111"),
        ("builder", "task-120", "lane-tight", "run-200-task-120"),
        ("builder", "task-130", META, "run-200-task-130"),
    ]
    assert ns["task-60.w1"].wait == until("run-50", "run-60", "run-200-task-105")
    assert ns["task-62.w2"].wait == until("run-200-task-62.w1")
    assert ns["task-110"].wait == until("run-200", "run-200-task-62.w1")
    assert ns["task-112"].wait == until("run-200", "run-200-task-62.w1", "run-200-task-111")
    assert ns["task-121"].wait == until("run-200-task-120")
    assert ns["task-125"].wait == OWNER
    assert ns["task-102"].wait == OWNER
    assert ns["task-70.c1"].wait == until("run-70")
    assert ns["task-141"].wait == until("run-70", "run-200-task-140")
    assert ns["task-144"].wait == until("run-70", "run-200-task-140", "run-200-task-142", "run-200-task-143")
    assert lane_caps(ns, ns["lane-a"])["agents"] == {"in_use": 3, "cap": 3, "scope": "lane"}
    assert lane_caps(ns, ns["lane-b"])["agents"] == {"in_use": 3, "cap": 3, "scope": "lane"}
    assert lane_caps(ns, ns["lane-a"])["jobs"] == {"in_use": 4, "cap": 4, "scope": "shared"}
    assert dangling(ns) == [] and stalled(ns) == []

    # Direct hosts.running() never scans state.of(Task) to rebuild lane task membership.
    of_calls: list[type[Any]] = []
    orig_of = State.of

    def tracked_of(self: State, cls: type[Any]) -> Any:
        of_calls.append(cls)
        return orig_of(self, cls)

    monkeypatch.setattr(State, "of", tracked_of)
    held, cap = hosts.running(ns, ns["task-101"])
    assert (held, cap) == (["run-50", "run-60", "run-200-task-105"], 3)
    assert Task not in of_calls
