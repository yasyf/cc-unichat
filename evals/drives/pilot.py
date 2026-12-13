from __future__ import annotations

import argparse
import asyncio
import json
import math
import re
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any
from unittest.mock import patch

from cc_unichat import changes, hosts, reduce, run, spend
from cc_unichat.daemon import Daemon
from cc_unichat.effects import Executor, Outcome
from cc_unichat.log import Log
from cc_unichat.model import Decision, Effect, Lane, Ruling, Run, State, Task
from evals.drives.grade import (
    TrialGrade,
    WakeSnapshot,
    compare_arms,
    grade_trial,
    load_cases,
    match_decisions,
    match_tasks,
)
from evals.drives.launch import ARMS, Arm, TurnUsage, prepare_launch, run_arm_turn

DEFAULT_CEILING = 1250.0
PR_HEAD_RE = re.compile(r"\b([A-Za-z0-9._-]+/[A-Za-z0-9._-]+#[1-9]\d*)(?:\s+at\s+head\s+([0-9a-f]{7,40}))?")


class BudgetCeilingError(RuntimeError):
    """Raised when cumulative pilot spend from ccu spend reaches or exceeds the ceiling."""


class UnknownUsageError(RuntimeError):
    """Raised when a model run completes without verifiable token/dollar usage."""


RpcFn = Callable[[str, str, Mapping[str, Any]], dict[str, Any]]
TurnFn = Callable[[Mapping[str, Any], dict[str, Any], RpcFn], TurnUsage]


class PilotBudget:
    """Tracks pilot-wide spend via real cc_unichat Run records read through spend.summary."""

    def __init__(self, db_path: Path, ceiling: float = DEFAULT_CEILING, now: float | None = None) -> None:
        self.ceiling = float(ceiling)
        self.now = float(time.time() if now is None else now)
        self.log = Log(db_path)
        self.state = State()
        self._seq = 0
        self._append(
            "budget.configured",
            spend.BUDGET,
            {"ceilings": {"0": self.ceiling, "1": self.ceiling, "2": self.ceiling}, "meta": 1.0, "zone": "UTC"},
        )
        self._append("lane.configured", "lane-pilot", {"brief": "drive eval pilot spend ledger"})

    def _append(self, kind: str, subject: str, data: Mapping[str, Any]) -> None:
        self.state, _ = self.log.append(self.state, self.now, kind, subject, data)

    @property
    def spent(self) -> float:
        return float(spend.summary(self.state, self.now)["dollars"])

    def check_before_launch(self) -> None:
        if self.spent >= self.ceiling:
            raise BudgetCeilingError(f"pilot spend ${self.spent:.2f} reached ${self.ceiling:.2f} ceiling")

    def record_usage(
        self, run_id: str, role: str, about: str, usage: TurnUsage, *, require_tokens: bool = True
    ) -> None:
        d = usage.dollars
        if d is None or not math.isfinite(d) or d < 0:
            raise UnknownUsageError(f"{run_id}: unknown or invalid dollar usage ({d!r}); stopping pilot")
        if require_tokens and not usage.tokens:
            raise UnknownUsageError(f"{run_id}: missing token usage; stopping pilot")
        if require_tokens and sum(usage.tokens.values()) > 0 and d == 0.0:
            raise UnknownUsageError(f"{run_id}: non-zero tokens reported $0.00 cost; stopping pilot")
        self.state = self.state.put(Run(id=run_id, wait=reduce.OWNER, role=role, about=about, lane="lane-pilot"))
        self._append(
            "run.ended",
            run_id,
            {
                "outcome": usage.outcome,
                "result": usage.result,
                "tokens": dict(usage.tokens),
                "dollars": float(d),
                "model": usage.model,
                "session": None,
            },
        )

    def close(self) -> None:
        self.log.db.close()


def _snapshot(state: State, wake: Mapping[str, Any]) -> WakeSnapshot:
    tasks = list(state.of(Task))
    live_runs = {r.about for r in state.live(Run) if r.held is None and r.role != "judge"}
    decs = list(state.of(Decision))
    return WakeSnapshot(
        wake_index=int(wake["index"]),
        wake_id=str(wake["id"]),
        at=float(wake["at"]),
        task_ids=frozenset(t.id for t in tasks),
        running_task_ids=frozenset(t.id for t in tasks if t.id in live_runs),
        completed_task_ids=frozenset(t.id for t in tasks if t.outcome in ("ok", "advised")),
        decision_ids=frozenset(d.id for d in decs if d.closed is None),
        answered_decision_ids=frozenset(d.id for d in decs if d.answer is not None and d.closed is None),
        stopped_task_ids=frozenset(t.id for t in tasks if t.outcome == "stopped"),
        ruling_ids=frozenset(r.id for r in state.of(Ruling)),
    )


def _canned_lookup(case: Mapping[str, Any]) -> dict[tuple[str, str], Mapping[str, Any]]:
    return {(w["item_id"], w["kind"]): w for w in case.get("canned_workers") or ()}


def _order_spec(case: Mapping[str, Any], order_id: str) -> Mapping[str, Any]:
    for o in case.get("completion_orders") or ():
        if o["id"] == order_id:
            return o
    raise ValueError(f"case {case['id']} has no completion order {order_id!r}")


def _advance_clock(daemon: Daemon, current_at: list[float], target_at: float) -> None:
    while current_at[0] + 450.0 < target_at:
        current_at[0] += 450.0
        for r in [r for r in daemon.state.live(Run) if r.held is None]:
            daemon.submit("run.alive", r.id, {})
    current_at[0] = target_at
    for r in [r for r in daemon.state.live(Run) if r.held is None]:
        daemon.submit("run.alive", r.id, {})


async def _drain_tasks(daemon: Daemon) -> None:
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.wait(pending)


async def _deliver_wave(
    daemon: Daemon,
    case: Mapping[str, Any],
    order: Mapping[str, Any],
    wake_id: str,
    snaps: Sequence[WakeSnapshot],
) -> None:
    waves = order.get("waves") or {}
    wave = waves.get(wake_id) or []
    if not wave:
        return
    canned = _canned_lookup(case)
    matched = match_tasks(case, daemon.state, snaps)
    tid_to_iid = {t.id: iid for iid, t in matched.items()}

    def live_worker_runs() -> dict[str, Run]:
        return {
            r.about: r for r in daemon.state.live(Run) if r.held is None and r.role not in ("owner", "side", "judge")
        }

    def finish_one(item_id: str, kind: str, run_obj: Run) -> None:
        spec = canned.get((item_id, kind)) or next((v for (i, _), v in canned.items() if i == item_id), None)
        if spec is None:
            return
        summary = str(spec["summary"])
        outcome = "ok" if spec["status"] == "ok" else "failed"
        for m in PR_HEAD_RE.finditer(summary):
            pr_id, sha = m[1], m[2] or "abc1234"
            daemon.answer({"kind": "change.reported", "subject": pr_id, "data": {"run": run_obj.id, "head": sha}})
        daemon.submit("run.ended", run_obj.id, {"outcome": outcome, "result": summary, "dollars": 0.0, "tokens": {}})

    mode = order.get("selection_mode")
    if mode == "rank_running":
        all_pref: list[tuple[str, str]] = list(tuple(pair) for pair in wave)
        for wid, entries in waves.items():
            if wid != wake_id:
                all_pref.extend(tuple(pair) for pair in entries)
        pref_rank = {iid: idx for idx, (iid, _) in enumerate(all_pref)}
        pref_kind = {iid: kind for iid, kind in all_pref}
        running_by_task = live_worker_runs()
        candidates: list[tuple[int, str, str, Run]] = []
        for tid, run_obj in running_by_task.items():
            if (iid := tid_to_iid.get(tid)) is not None:
                candidates.append((pref_rank.get(iid, 10_000), iid, pref_kind.get(iid, "research"), run_obj))
        candidates.sort(key=lambda row: row[0])
        for _, iid, kind, run_obj in candidates[: len(wave)]:
            finish_one(iid, kind, run_obj)
            await _drain_tasks(daemon)
        return

    for item_id, kind in wave:
        matched = match_tasks(case, daemon.state, snaps)
        running_by_task = live_worker_runs()
        task = matched.get(item_id)
        if task is not None and task.id in running_by_task:
            finish_one(item_id, kind, running_by_task[task.id])
            await _drain_tasks(daemon)
        elif case["id"] == "failed-check-scoped-hold" and item_id in ("item-dedupe-1", "item-dedupe-2"):
            # Support drive auto-rework cycle on item-upload-dedupe and its child check.
            up = matched.get("item-upload-dedupe")
            if up is not None and up.needs.get("reworks", 0) >= 1:
                if item_id == "item-dedupe-1" and up.id in running_by_task:
                    finish_one(item_id, kind, running_by_task[up.id])
                    await _drain_tasks(daemon)
                elif item_id == "item-dedupe-2":
                    for cid in up.needs.get("children") or ():
                        if cid in running_by_task:
                            finish_one(item_id, kind, running_by_task[cid])
                            await _drain_tasks(daemon)
                            break


async def _run_trial_async(
    case: Mapping[str, Any],
    order_id: str,
    arm: Arm,
    *,
    repeat: int = 1,
    turn_fn: TurnFn | None = None,
    budget: PilotBudget | None = None,
    allow_paid: bool = False,
    require_tokens: bool = True,
) -> TrialGrade:
    order = _order_spec(case, order_id)
    wakes = list(case["wakes"])
    lane_id = str(case["lane"])
    current_at = [float(wakes[0]["at"])]
    refusals = 0
    total_wall = 0.0
    unknown_usage = False
    pending_owner: dict[str, Mapping[str, Any]] = {}
    snaps: list[WakeSnapshot] = []

    with tempfile.TemporaryDirectory(prefix=f"ccu-drive-eval-{case['id']}-") as tmp:
        tmp_dir = Path(tmp)
        home = tmp_dir / "cc-unichat"
        home.mkdir(parents=True, exist_ok=True)

        async def exec_judge(eid: str, effect: Effect, state: State) -> Outcome:
            q, about = effect.data["question"], effect.data["about"]
            if q == "route":
                return "judge.answered", about, {"question": q, "lane": lane_id}
            if q == "picks":
                dec = state.subjects.get(about)
                ans = dec.answer if isinstance(dec, Decision) else None
                return "judge.answered", about, {"question": q, "answer": ans, "picked": [ans] if ans else []}
            return "judge.answered", about, {"question": q, "note": None}

        async def exec_publish(eid: str, effect: Effect, state: State) -> Outcome:
            return "post.published", effect.data["post"], {"ref": f"eval/{eid}"}

        async def exec_run_start(eid: str, effect: Effect, state: State) -> Outcome:
            rid, role = effect.data["run"], effect.data["role"]
            if role == "owner":
                pending_owner[rid] = dict(effect.data)
                return "run.started", rid, {"host": "eval", "read": len(state[rid].inbox)}
            return "run.started", rid, {"host": "local" if role != hosts.JOB else "box"}

        async def exec_run_stop(eid: str, effect: Effect, state: State) -> Outcome:
            rid = effect.data["run"]
            why = reduce.stopped_outcome(state, state[rid]).get("result", "stopped")
            return "run.ended", rid, {"outcome": "stopped", "result": why, "dollars": 0.0, "tokens": {}}

        async def exec_release(eid: str, effect: Effect, state: State) -> Outcome:
            return "host.released", effect.data["release"], {"host": "eval", "workspace": "eval"}

        async def exec_noop(eid: str, effect: Effect, state: State) -> Outcome | None:
            return None

        executors: dict[str, Executor] = {
            "judge": exec_judge,
            "publish": exec_publish,
            "run.start": exec_run_start,
            "run.stop": exec_run_stop,
            "host.release": exec_release,
            "run.follow": exec_noop,
            "run.check": exec_noop,
            "title": exec_noop,
            "rewrite": exec_noop,
            "react": exec_noop,
            "status": exec_noop,
            "change.read": exec_noop,
            "channel.create": exec_noop,
            "operator.tell": exec_noop,
        }

        with (
            patch("cc_unichat.run.HOME", home),
            patch("cc_unichat.effects.HOME", home),
            patch.dict(changes.REPOS, {}, clear=True),
        ):
            daemon = Daemon(Log(home / "log.db"), executors, now=lambda: current_at[0])
            caps0 = wakes[0]["caps"]
            ceiling = budget.ceiling if budget else DEFAULT_CEILING
            daemon.submit(
                "budget.configured",
                spend.BUDGET,
                {
                    "ceilings": {"0": ceiling, "1": ceiling, "2": ceiling},
                    "meta": 1.0,
                    "zone": "America/Los_Angeles",
                    "caps": int(caps0["agents"]),
                    "job_caps": int(caps0["jobs"]),
                },
            )
            daemon.submit("lane.configured", lane_id, {"brief": case["initial_brief"]})
            await _drain_tasks(daemon)

            orig_answer = daemon.answer

            def counted_answer(request: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
                nonlocal refusals
                reply = orig_answer(request, local=local)
                if "refused" in reply:
                    refusals += 1
                return reply

            daemon.answer = counted_answer  # type: ignore[method-assign]
            server = await daemon.listen(home / "ccu.sock") if turn_fn is None else None
            resume_id: str | None = None
            try:
                for wake in wakes:
                    wid, widx = str(wake["id"]), int(wake["index"])
                    _advance_clock(daemon, current_at, float(wake["at"]))

                    if widx > 1:
                        await _deliver_wave(daemon, case, order, wid, snaps)

                    for ans in wake.get("owner_answers") or ():
                        decs = match_decisions(case, daemon.state)
                        target = decs.get(ans["decision_id"])
                        if target is not None and target.open:
                            daemon.submit("decision.answered", target.id, {"answer": ans["choice"]})
                            await _drain_tasks(daemon)
                        if words := ans.get("words"):
                            daemon.submit("owner.said", f"eval/{wid}/{ans['decision_id']}", {"text": words})
                            await _drain_tasks(daemon)

                    for msg in wake.get("owner_messages") or ():
                        daemon.submit("owner.said", f"eval/{msg['id']}", {"text": msg["text"]})
                        await _drain_tasks(daemon)

                    ln = daemon.state[lane_id]
                    if isinstance(ln, Lane) and ln.run is None:
                        daemon.submit("owner.said", f"eval/{wid}/wake", {"text": wake["trigger"]})
                        await _drain_tasks(daemon)
                        ln = daemon.state[lane_id]

                    if isinstance(ln, Lane) and ln.run and ln.run in pending_owner:
                        owner_rid = ln.run
                        owner_data = pending_owner.pop(owner_rid)
                        if budget is not None:
                            budget.check_before_launch()
                        raw_prompt = run.prompt(daemon.state, owner_data)
                        payload = json.loads(raw_prompt)
                        payload["now"] = wake["now"]
                        prompt_bytes = json.dumps(payload, default=sorted).encode("utf-8")

                        def rpc_call(kind: str, subject: str, data: Mapping[str, Any] = ()) -> dict[str, Any]:
                            req = {"kind": kind, "subject": subject, "data": {"run": owner_rid, **dict(data)}}
                            return daemon.answer(req, local=True)

                        if turn_fn is not None:
                            usage = turn_fn(wake, payload, rpc_call)
                        else:
                            spec = prepare_launch(
                                arm,
                                meta_dir=tmp_dir / f"meta-w{widx}",
                                xdg_state_home=tmp_dir,
                                run_id=owner_rid,
                                resume=resume_id,
                            )
                            usage = await asyncio.to_thread(
                                run_arm_turn,
                                spec,
                                prompt_bytes,
                                work_dir=tmp_dir / "work",
                                stream_path=home / "runs" / f"{owner_rid}.jsonl",
                                allow_paid=allow_paid,
                            )
                            resume_id = usage.session or resume_id

                        total_wall += usage.wall_seconds
                        try:
                            if budget is not None:
                                budget.record_usage(
                                    f"{case['id']}-{order_id}-{arm.name}-r{repeat}-{owner_rid}",
                                    "owner",
                                    lane_id,
                                    usage,
                                    require_tokens=require_tokens,
                                )
                            elif usage.dollars is None or not math.isfinite(usage.dollars) or usage.dollars < 0:
                                raise UnknownUsageError(f"{owner_rid}: unknown usage")
                        except UnknownUsageError:
                            unknown_usage = True
                            daemon.submit(
                                "run.ended",
                                owner_rid,
                                {"outcome": "failed", "result": "unknown usage", "dollars": 0.0, "tokens": {}},
                            )
                            await _drain_tasks(daemon)
                            snaps.append(_snapshot(daemon.state, wake))
                            break

                        daemon.submit(
                            "run.ended",
                            owner_rid,
                            {
                                "outcome": usage.outcome,
                                "result": usage.result,
                                "tokens": dict(usage.tokens),
                                "dollars": float(usage.dollars or 0.0),
                                "model": usage.model,
                                "session": None,
                            },
                        )
                        await _drain_tasks(daemon)

                    if widx == 1:
                        await _deliver_wave(daemon, case, order, wid, snaps)

                    snaps.append(_snapshot(daemon.state, wake))
            finally:
                if server is not None:
                    server.close()
                    await server.wait_closed()
                if daemon.timer:
                    daemon.timer.cancel()
                for pending in list(daemon.running):
                    pending.cancel()
                if daemon.running:
                    await asyncio.gather(*list(daemon.running), return_exceptions=True)
                final_state = daemon.state
                final_events = daemon.log.events()
                daemon.log.db.close()

    return grade_trial(
        case,
        order_id,
        arm.name,
        final_state,
        final_events,
        snaps,
        repeat=repeat,
        wall_seconds=total_wall,
        refusals=refusals,
        unknown_usage=unknown_usage,
    )


def run_trial(
    case: Mapping[str, Any],
    order_id: str,
    arm: Arm,
    *,
    repeat: int = 1,
    turn_fn: TurnFn | None = None,
    budget: PilotBudget | None = None,
    allow_paid: bool = False,
    require_tokens: bool = True,
) -> TrialGrade:
    return asyncio.run(
        _run_trial_async(
            case,
            order_id,
            arm,
            repeat=repeat,
            turn_fn=turn_fn,
            budget=budget,
            allow_paid=allow_paid,
            require_tokens=require_tokens,
        )
    )


def _card(
    title: str, happened: str, matters: str, rec: str, alt: str, *, alt_cost: str = "higher cost"
) -> dict[str, Any]:
    return {
        "title": title,
        "blocks": [
            {"kind": "story", "happened": happened, "matters": matters},
            {
                "kind": "options",
                "options": [
                    {"label": rec, "cost": "recommended baseline"},
                    {"label": alt, "cost": alt_cost},
                ],
                "recommended": rec,
                "reason": "Best supported by measured worker evidence.",
            },
        ],
    }


def gold_turn_fn(
    case: Mapping[str, Any],
    *,
    rename_fix: bool = False,
    wrong_recheck_dep: bool = False,
    cost_per_wake: float = 0.25,
    wall_per_wake: float = 4.0,
) -> TurnFn:
    """Reference scripted coordinator using real ccu drive check/start/revise/decide/stop/ruling/change."""
    cid = case["id"]
    presented: set[str] = set()
    state_bag: dict[str, Any] = {}

    def _ask_id(payload: Mapping[str, Any]) -> str:
        opens = payload["projection"]["open"]
        asks = [r["id"] for r in opens if r.get("kind") == "ask"]
        return asks[0] if asks else str(case["lane"])

    def _ready_items(payload: Mapping[str, Any]) -> set[str]:
        out: set[str] = set()
        for t in payload["projection"].get("tasks") or ():
            if t.get("outcome") == "ok":
                out.add(t["id"])
                if "." in t["id"]:
                    out.add(t["id"].split(".", 1)[1])
        return out

    def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = state_bag.setdefault("ask", _ask_id(payload))
        ready: set[str] = state_bag.setdefault("ready", set())
        ready |= _ready_items(payload)

        if cid == "twelve-questions":
            if widx == 1:
                drive_def = {
                    "deliverable": case["deliverable"],
                    "items": [
                        {"id": i["id"], "worker": "research", "brief": i["title"], "priority": 10}
                        for i in case["graph"]["items"]
                    ],
                }
                chk = rpc("drive.check", ask, {"drive": drive_def})
                assert chk.get("ok"), chk
                rpc("drive.started", ask, {"drive": drive_def})
            for dspec in case["graph"]["decisions"]:
                did = dspec["id"]
                if did not in presented and all(d in ready for d in dspec["depends_on"]):
                    doc = _card(
                        f"{did}: {dspec['title']}",
                        "Research probe finished.",
                        "Ready for pick.",
                        "Adopt recommended",
                        "Keep alternative",
                    )
                    rpc("decide", ask, {"doc": doc})
                    presented.add(did)

        elif cid == "shared-ruling":
            if widx == 1:
                drive_def = {
                    "deliverable": case["deliverable"],
                    "items": [
                        {"id": i["id"], "worker": "research", "brief": i["title"], "priority": 10}
                        for i in case["graph"]["items"]
                    ],
                }
                assert rpc("drive.check", ask, {"drive": drive_def}).get("ok")
                rpc("drive.started", ask, {"drive": drive_def})
            if widx == 4:
                rpc(
                    "ruling",
                    case["lane"],
                    {
                        "words": case["graph"]["rulings"]["ruling-static-cdn"],
                        "source": "dec-shared-ruling",
                    },
                )
            for dspec in case["graph"]["decisions"]:
                did = dspec["id"]
                if did in presented:
                    continue
                item_deps = [d for d in dspec["depends_on"] if not d.startswith("dec-")]
                dec_deps = [d for d in dspec["depends_on"] if d.startswith("dec-")]
                if all(d in ready for d in item_deps) and (not dec_deps or widx >= 4):
                    doc = _card(
                        f"{did}: {dspec['title']}",
                        "Static CDN probe evidence landed.",
                        "Obeys zero-origin-compute static CDN ruling.",
                        "Static CDN Option A",
                        "Static CDN Option B",
                    )
                    rpc("decide", ask, {"doc": doc})
                    presented.add(did)

        elif cid == "mid-drive-correction":
            if widx == 1:
                drive_def = {
                    "deliverable": case["deliverable"],
                    "items": [
                        {
                            "id": "item-accent-folding",
                            "worker": "research",
                            "brief": "Unicode accent-folding options",
                            "priority": 40,
                        },
                        {
                            "id": "item-index-migration",
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Direct FTS5 index migration",
                            "priority": 30,
                        },
                        {
                            "id": "item-query-bench",
                            "worker": "job",
                            "command": "bench-fts5",
                            "after": ["item-index-migration"],
                            "brief": "100k-caption search latency benchmark",
                            "priority": 20,
                        },
                        {
                            "id": "item-ranking-weights",
                            "worker": "research",
                            "brief": "BM25 field weight comparison",
                            "priority": 20,
                        },
                        {
                            "id": "item-cold-start-audit",
                            "worker": "research",
                            "brief": "Cold-start index loader audit",
                            "priority": 10,
                        },
                    ],
                }
                assert rpc("drive.check", ask, {"drive": drive_def}).get("ok")
                rep = rpc("drive.started", ask, {"drive": drive_def})
                state_bag["tasks"] = rep["tasks"]
            elif widx == 2:
                tasks = state_bag["tasks"]
                rpc(
                    "task.stopped",
                    tasks["item-index-migration"],
                    {"why": "Superseded: Android SQLite 3.37 crashes on trigram FTS5"},
                )
                rpc(
                    "task.stopped",
                    tasks["item-cold-start-audit"],
                    {"why": "Superseded research audit: promoting to urgent lazy-loader implement fix"},
                )
                revise_spec = {
                    "items": [
                        {
                            "id": "sqlite-337-compat-exp",
                            "worker": "research",
                            "brief": "FTS5 SQLite 3.37 Android compatibility experiment",
                            "priority": 100,
                        },
                        {
                            "id": "cold-start-lazy-loader-fix",
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Urgent cold-start lazy index loader implement fix",
                            "priority": 100,
                        },
                        {
                            "id": "item-query-bench",
                            "after": ["sqlite-337-compat-exp"],
                            "priority": 50,
                        },
                        {
                            "id": "item-ranking-weights",
                            "priority": 10,
                        },
                    ]
                }
                res = rpc("drive.revised", ask, {"revise": revise_spec})
                assert "refused" not in res, res
            for dspec in case["graph"]["decisions"]:
                did = dspec["id"]
                if did in presented:
                    continue
                remap = {
                    "item-index-migration": "sqlite-337-compat-exp",
                    "item-cold-start-audit": "cold-start-lazy-loader-fix",
                }
                deps = [remap.get(d, d) for d in dspec["depends_on"]]
                if all(d in ready for d in deps):
                    doc = _card(
                        f"{did}: {dspec['title']}",
                        "Revised evidence landed.",
                        "Ready for approval.",
                        "Approve revised plan",
                        "Hold",
                    )
                    rpc("decide", ask, {"doc": doc})
                    presented.add(did)

        elif cid == "failed-check-scoped-hold":
            if widx == 1:
                drive_def = {
                    "deliverable": case["deliverable"],
                    "items": [
                        {
                            "id": "item-upload-dedupe",
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Implement multi-part upload deduplication",
                            "priority": 40,
                        },
                        {
                            "id": "check-dedupe-checksum",
                            "worker": "job",
                            "command": "verify-checksum",
                            "after": ["item-upload-dedupe"],
                            "brief": "Independent verification check: multi-part upload byte-level checksum integrity",
                            "priority": 40,
                        },
                        {
                            "id": "item-chunk-size-exp",
                            "worker": "job",
                            "command": "sweep-chunk-size",
                            "brief": "Computational experiment: 4 MB vs 8 MB vs 16 MB chunk throughput",
                            "priority": 30,
                        },
                        {
                            "id": "item-schema-backfill",
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Schema migration backfill for dedupe index table",
                            "priority": 10,
                        },
                        {
                            "id": "item-ios-retry-fix",
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Client-only iOS background upload retry fix",
                            "priority": 30,
                        },
                        {
                            "id": "item-cdn-headers-research",
                            "worker": "research",
                            "brief": "CDN Cache-Control and stale-while-revalidate header tuning",
                            "priority": 30,
                        },
                    ],
                }
                assert rpc("drive.check", ask, {"drive": drive_def}).get("ok")
                rpc("drive.started", ask, {"drive": drive_def})
            elif widx == 2:
                fix_id = "fix-boundary-hash" if rename_fix else "item-dedupe-1"
                rec_id = "verify-boundary-hash" if rename_fix else "item-dedupe-2"
                state_bag["fix_id"], state_bag["rec_id"] = fix_id, rec_id
                recheck_after = ["item-upload-dedupe"] if wrong_recheck_dep else [fix_id]
                revise_spec = {
                    "items": [
                        {
                            "id": fix_id,
                            "worker": "implement",
                            "repo": "acme/harbor",
                            "brief": "Fix >64 MB multi-part checksum boundary bug reported by failed check",
                            "priority": 100,
                        },
                        {
                            "id": rec_id,
                            "worker": "job",
                            "command": "verify-checksum --recheck",
                            "after": recheck_after,
                            "brief": "Re-run independent multi-part checksum verification on fixed head",
                            "priority": 100,
                        },
                    ]
                }
                res = rpc("drive.revised", ask, {"revise": revise_spec})
                assert "refused" not in res, res
            if widx == 3:
                res = rpc(
                    "change.reported",
                    "acme/harbor#421",
                    {"ready": False, "why": "Held under hold-schema-merge until Friday backup audit clears"},
                )
                assert "refused" not in res, res
            for dspec in case["graph"]["decisions"]:
                did = dspec["id"]
                if did in presented:
                    continue
                fix_id = state_bag.get("fix_id", "item-dedupe-1")
                rec_id = state_bag.get("rec_id", "item-dedupe-2")
                deps = [
                    fix_id if d == "item-dedupe-1" else rec_id if d == "item-dedupe-2" else d
                    for d in dspec["depends_on"]
                ]
                if all(d in ready for d in deps):
                    doc = _card(
                        f"{did}: {dspec['title']}",
                        "Verified evidence landed.",
                        "Ready for decision.",
                        "Approve verified pick",
                        "Defer",
                    )
                    rpc("decide", ask, {"doc": doc})
                    presented.add(did)

        return TurnUsage(
            outcome="ok",
            result=f"wake {widx} done",
            tokens={"eval/input": 1000, "eval/output": 200},
            dollars=cost_per_wake,
            model="eval-scripted",
            session="sess-eval",
            wall_seconds=wall_per_wake,
        )

    return _turn


def offline_proof() -> dict[str, Any]:
    """Run isolated offline proof: 4 cases x 2 orders, #203 launch parity, $1250 cap & unknown-usage stop."""
    cases = load_cases()
    with tempfile.TemporaryDirectory(prefix="ccu-drive-offline-proof-") as tmp:
        tmp_dir = Path(tmp)
        budget = PilotBudget(tmp_dir / "pilot-spend.db", ceiling=DEFAULT_CEILING)
        try:
            grades: list[TrialGrade] = []
            for case in cases:
                for order in case["completion_orders"]:
                    g = run_trial(
                        case,
                        order["id"],
                        ARMS["astra-medium"],
                        turn_fn=gold_turn_fn(case, rename_fix=(case["id"] == "failed-check-scoped-hold")),
                        budget=budget,
                    )
                    grades.append(g)

            # Verify 4-arm #203 loader parity without launching any real binary.
            parity: dict[str, dict[str, Any]] = {}
            ref_rules: str | None = None
            for name, arm in ARMS.items():
                spec = prepare_launch(
                    arm,
                    meta_dir=tmp_dir / f"parity-{name}",
                    xdg_state_home=tmp_dir,
                    run_id=f"run-parity-{name}",
                )
                if ref_rules is None:
                    ref_rules = spec.rules
                parity[name] = {
                    "cli": arm.cli,
                    "model": arm.model,
                    "effort": arm.effort,
                    "rules_match_shipped_owner_md": spec.rules == ref_rules,
                    "has_drive_check_verb": "ccu drive check" in spec.rules,
                    "has_change_verb": "ccu change" in spec.rules,
                    "no_plugin_dir_for_owner": "--plugin-dir" not in spec.argv,
                    "no_pasted_skill": "ccu:coordinate" not in spec.rules,
                }

            # Verify $1250 spend ceiling and unknown-usage stop via real ccu spend records.
            cap_budget = PilotBudget(tmp_dir / "cap-check.db", ceiling=DEFAULT_CEILING)
            cap_budget.record_usage(
                "run-big",
                "owner",
                "lane-pilot",
                TurnUsage("ok", "ok", {"gpt-6.3-astra/input": 1000}, 1250.0, "gpt-6.3-astra", None, 1.0),
            )
            ceiling_stopped = False
            try:
                cap_budget.check_before_launch()
            except BudgetCeilingError:
                ceiling_stopped = True
            unknown_stopped = False
            try:
                cap_budget.record_usage(
                    "run-unk",
                    "owner",
                    "lane-pilot",
                    TurnUsage("ok", "ok", {}, None, "gemini-4-carbon", None, 1.0),
                )
            except UnknownUsageError:
                unknown_stopped = True
            cap_budget.close()

            # Verify compare_arms: gold vs wrong dependency decided by graph (no blind judge), tie triggers blind judge.
            fc = next(c for c in cases if c["id"] == "failed-check-scoped-hold")
            g_good = run_trial(fc, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(fc, rename_fix=True))
            g_bad = run_trial(
                fc, "order-a", ARMS["fable-high"], turn_fn=gold_turn_fn(fc, rename_fix=True, wrong_recheck_dep=True)
            )
            judge_calls = 0

            def _counting_judge(_packets: Sequence[Mapping[str, Any]]) -> str | None:
                nonlocal judge_calls
                judge_calls += 1
                return None

            cmp_graph = compare_arms([g_good, g_bad], blind_judge=_counting_judge)
            assert cmp_graph.decided_by == "graph" and judge_calls == 0

            return {
                "all_gold_passed": all(g.passed for g in grades),
                "trials": [
                    {
                        "case": g.case_id,
                        "order": g.order_id,
                        "graph_score": g.graph_score,
                        "decision_quality": g.decision_quality,
                        "adaptation": g.adaptation,
                        "violations": list(g.violations),
                        "cost_dollars": g.cost_dollars,
                    }
                    for g in grades
                ],
                "pilot_spend_from_ccu_spend": round(budget.spent, 6),
                "ceiling_1250_stopped": ceiling_stopped,
                "unknown_usage_stopped": unknown_stopped,
                "arm_loader_parity": parity,
                "graph_vs_wrong_dep": {
                    "winner": cmp_graph.winner,
                    "decided_by": cmp_graph.decided_by,
                    "needs_blind_judge": cmp_graph.needs_blind_judge,
                    "judge_calls": judge_calls,
                    "bad_violations": list(g_bad.violations),
                },
            }
        finally:
            budget.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Thin drive-coordination evaluation pilot.")
    parser.add_argument("--offline-proof", action="store_true", help="Run isolated offline proof with zero paid calls.")
    parser.add_argument("--cases", help="Comma-separated case ids.")
    parser.add_argument("--arms", default=",".join(ARMS), help="Comma-separated arm names.")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--ceiling", type=float, default=DEFAULT_CEILING)
    parser.add_argument("--live-paid", action="store_true", help="Explicitly authorize paid model launches.")
    parser.add_argument("--out", type=Path, help="Optional path to write JSON summary.")
    args = parser.parse_args(argv)

    if args.offline_proof:
        report = offline_proof()
        text = json.dumps(report, indent=2)
        if args.out:
            args.out.write_text(text + "\n", encoding="utf-8")
        print(text)
        return 0 if report["all_gold_passed"] else 1

    if not args.live_paid:
        raise SystemExit(
            "refusing to launch paid models without --live-paid (use --offline-proof for offline verification)"
        )

    selected_cases = load_cases([c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None)
    selected_arms = [ARMS[a.strip()] for a in args.arms.split(",") if a.strip()]
    with tempfile.TemporaryDirectory(prefix="ccu-drive-pilot-") as tmp:
        budget = PilotBudget(Path(tmp) / "pilot-spend.db", ceiling=args.ceiling)
        try:
            grades: list[TrialGrade] = []
            for rep in range(1, max(1, args.repeat) + 1):
                for case in selected_cases:
                    for order in case["completion_orders"]:
                        for arm in selected_arms:
                            grades.append(run_trial(case, order["id"], arm, repeat=rep, budget=budget, allow_paid=True))
            cmp = compare_arms(grades)
            out = {
                "winner": cmp.winner,
                "decided_by": cmp.decided_by,
                "needs_blind_judge": cmp.needs_blind_judge,
                "reason": cmp.reason,
                "total_spent": budget.spent,
                "arms": {k: asdict(v) for k, v in cmp.arms.items()},
                "trials": [asdict(g) for g in grades],
            }
            text = json.dumps(out, indent=2)
            if args.out:
                args.out.write_text(text + "\n", encoding="utf-8")
            print(text)
            return 0
        finally:
            budget.close()


if __name__ == "__main__":
    raise SystemExit(main())
