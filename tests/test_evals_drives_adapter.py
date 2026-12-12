from __future__ import annotations

from evals import run as eval_run


def test_parse_ccu_call_supports_structured_drive_verbs_and_flags() -> None:
    drive_start = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=1.0,
            verb="ccu",
            argv=("ccu", "drive", "start", "lane-sync", '{"deliverable":"d","items":[]}', "--ledger", "started drive"),
        )
    )
    assert drive_start is not None
    assert drive_start.subcmd == "drive start"
    assert drive_start.pos == ("lane-sync", '{"deliverable":"d","items":[]}')
    assert drive_start.opts == {"--ledger": ("started drive",)}

    drive_revise = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=2.0,
            verb="ccu",
            argv=("ccu", "drive", "revise", "lane-sync", '{"name":"exp","verify":true}', "--ledger", "revised exp"),
        )
    )
    assert drive_revise is not None
    assert drive_revise.subcmd == "drive revise"
    assert drive_revise.pos == ("lane-sync", '{"name":"exp","verify":true}')
    assert drive_revise.opts == {"--ledger": ("revised exp",)}

    drive_stop = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=3.0,
            verb="ccu",
            argv=("ccu", "drive", "stop", "lane-sync", "done", "--owner", "operator"),
        )
    )
    assert drive_stop is not None
    assert drive_stop.subcmd == "drive stop"
    assert drive_stop.pos == ("lane-sync", "done")
    assert drive_stop.opts == {"--owner": ("operator",)}

    sched = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=4.0,
            verb="ccu",
            argv=("ccu", "schedule", "task-12", "--priority", "10", "--after", "task-10", "--after", "dec-11"),
        )
    )
    assert sched is not None
    assert sched.subcmd == "schedule"
    assert sched.pos == ("task-12",)
    assert sched.opts == {"--priority": ("10",), "--after": ("task-10", "dec-11")}

    sched_clear = eval_run.parse_ccu_call(
        eval_run.StubCall(wall=5.0, verb="ccu", argv=("ccu", "schedule", "task-12", "--clear-after"))
    )
    assert sched_clear is not None
    assert sched_clear.flags == {"--clear-after": True}

    task_dag = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=6.0,
            verb="ccu",
            argv=(
                "ccu",
                "task",
                "ask-22001",
                "probe",
                "--role",
                "research",
                "--after",
                "task-1",
                "--priority",
                "5",
            ),
        )
    )
    assert task_dag is not None
    assert task_dag.subcmd == "task"
    assert task_dag.pos == ("ask-22001", "probe")
    assert task_dag.opts["--after"] == ("task-1",)
    assert task_dag.opts["--priority"] == ("5",)

    job_call = eval_run.parse_ccu_call(
        eval_run.StubCall(
            wall=7.0,
            verb="ccu",
            argv=(
                "ccu",
                "job",
                "ask-24001",
                "--host",
                "box",
                "--title",
                "chunk exp",
                "--after",
                "task-1",
                "--priority",
                "3",
                "--yield",
                "pytest",
                "-q",
            ),
        )
    )
    assert job_call is not None
    assert job_call.subcmd == "job"
    assert job_call.flags == {"--yield": True}
    assert job_call.opts["--host"] == ("box",)
    assert job_call.opts["--after"] == ("task-1",)
    assert job_call.opts["--priority"] == ("3",)
    assert job_call.pos == ("ask-24001", "pytest", "-q")
