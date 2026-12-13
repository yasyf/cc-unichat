from __future__ import annotations

import argparse
import asyncio
import datetime
import json
import math
import os
import re
import subprocess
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
from cc_unichat.model import Decision, Effect, Lane, Run, State, Task
from evals.drives.grade import (
    TrialGrade,
    WakeSnapshot,
    _handle_hit,
    _role_ok,
    _tokens,
    compare_arms,
    grade_trial,
    is_card_draft_task,
    load_cases,
    match_card_draft_decision,
    match_decisions,
    match_tasks,
)
from evals.drives.launch import (
    ARMS,
    EVAL_RULES,
    Arm,
    LaunchSpec,
    TurnUsage,
    build_ccu_shim,
    gemini_mcp_servers,
    isolated_prompt,
    preflight_arm_async,
    preflight_arms,
    prepare_launch,
    prepare_launch_async,
    run_arm_turn,
    verify_launch_ready,
)
from evals.drives.transcript import TrialRecorder, checkpoint_db, default_trials_dir, extract_secret_values
from evals.run import GEMINI_EXCLUDED_TOOLS

DEFAULT_CEILING = 1250.0
DEFAULT_MAX_DRAIN_WAKES = 16
PST = datetime.timezone(datetime.timedelta(hours=-8), "PST")
PR_HEAD_RE = re.compile(r"\b([A-Za-z0-9._-]+/[A-Za-z0-9._-]+#[1-9]\d*)(?:\s+at\s+head\s+([0-9a-f]{7,40}))?")


class BudgetCeilingError(RuntimeError):
    """Raised when cumulative pilot spend from ccu spend reaches or exceeds the ceiling."""


class UnknownUsageError(RuntimeError):
    """Raised when a model run completes without verifiable token/dollar usage."""


RpcFn = Callable[[str, str, Mapping[str, Any]], dict[str, Any]]
TurnFn = Callable[[Mapping[str, Any], dict[str, Any], RpcFn], TurnUsage]


def _check_usage(run_id: str, u: TurnUsage, *, require_tokens: bool = True) -> float:
    if u.dollars is None or isinstance(u.dollars, bool) or not math.isfinite(u.dollars) or u.dollars < 0:
        raise UnknownUsageError(f"{run_id}: unknown dollar usage ({u.dollars!r}); stopping pilot")
    if require_tokens and (
        not u.tokens
        or any(isinstance(v, bool) or v < 0 for v in u.tokens.values())
        or sum(u.tokens.values()) <= 0
        or u.dollars == 0.0
    ):
        raise UnknownUsageError(f"{run_id}: missing or unpriced token usage; stopping pilot")
    return float(u.dollars)


def load_saved_trials(path: Path) -> list[dict[str, Any]]:
    """Load saved trial records from an append-only JSONL file (empty if missing)."""
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for lineno, raw in enumerate(f, 1):
            if not (line := raw.strip()):
                continue
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"{path}:{lineno}: expected JSON object")
            rows.append(row)
    return rows


def saved_spend(path: Path) -> float:
    """Sum actual cost_dollars across saved trials; fail closed on unknown or invalid spend."""
    total = 0.0
    for idx, row in enumerate(load_saved_trials(path), 1):
        if row.get("unknown_usage"):
            raise UnknownUsageError(f"{path} record {idx}: saved trial has unknown_usage; stopping pilot")
        c = row.get("cost_dollars")
        if c is None or isinstance(c, bool) or not isinstance(c, int | float) or not math.isfinite(c) or c < 0:
            raise UnknownUsageError(f"{path} record {idx}: unknown cost_dollars ({c!r}); stopping pilot")
        total += float(c)
    return round(total, 6)


def append_trial(path: Path, grade: TrialGrade) -> None:
    """Append one completed trial as a single JSONL line without overwriting earlier trials."""
    path.parent.mkdir(parents=True, exist_ok=True)
    need_nl = False
    if path.exists() and path.stat().st_size > 0:
        with path.open("rb") as rf:
            rf.seek(-1, os.SEEK_END)
            need_nl = rf.read(1) != b"\n"
    line = ("\n" if need_nl else "") + json.dumps(asdict(grade)) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        fh = os.fdopen(fd, "a", encoding="utf-8")
    except BaseException:
        os.close(fd)
        raise
    with fh:
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())


class PilotBudget:
    """Tracks pilot-wide spend via real cc_unichat Run records read through spend.summary."""

    def __init__(self, db_path: Path, ceiling: float = DEFAULT_CEILING, now: float | None = None) -> None:
        self.ceiling, self.now = float(ceiling), float(time.time() if now is None else now)
        self.log, self.state = Log(db_path), State()
        c = {"0": self.ceiling, "1": self.ceiling, "2": self.ceiling}
        self._append("budget.configured", spend.BUDGET, {"ceilings": c, "meta": 1.0, "zone": "UTC"})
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
        self,
        run_id: str,
        role: str,
        about: str,
        u: TurnUsage,
        *,
        require_tokens: bool = True,
        session: str | None = None,
    ) -> None:
        usd = _check_usage(run_id, u, require_tokens=require_tokens)
        self.state = self.state.put(Run(id=run_id, wait=reduce.OWNER, role=role, about=about, lane="lane-pilot"))
        end = {"outcome": u.outcome, "result": u.result, "tokens": dict(u.tokens), "dollars": usd}
        self._append("run.ended", run_id, end | {"model": u.model, "session": session})

    def close(self) -> None:
        self.log.db.close()


def _snapshot(state: State, wake: Mapping[str, Any]) -> WakeSnapshot:
    tasks, decs = list(state.of(Task)), list(state.of(Decision))
    done = frozenset(t.id for t in tasks if t.outcome in ("ok", "advised"))
    open_d = frozenset(d.id for d in decs if d.closed is None or d.answer is not None)
    ans_d = frozenset(d.id for d in decs if d.answer is not None)
    return WakeSnapshot(
        int(wake["index"]), str(wake["id"]), float(wake["at"]), frozenset(t.id for t in tasks), done, open_d, ans_d
    )


def _advance_clock(daemon: Daemon, cur_at: list[float], target_at: float) -> None:
    while cur_at[0] + 450.0 < target_at:
        cur_at[0] += 450.0
        for r in [r for r in daemon.state.live(Run) if r.held is None]:
            daemon.submit("run.alive", r.id, {})
    cur_at[0] = target_at
    for r in [r for r in daemon.state.live(Run) if r.held is None]:
        daemon.submit("run.alive", r.id, {})


async def _drain(daemon: Daemon) -> None:
    while pending := [t for t in daemon.running if not t.done()]:
        await asyncio.wait(pending)


def _actual_kinds(task: Task) -> tuple[str, ...]:
    if task.needs.get("node") == "check":
        return ("check", "job")
    if task.role == hosts.JOB:
        return ("job", "check", "experiment")
    if task.role == "implement":
        return ("implement",)
    if task.role == "builder":
        return ("implement", "experiment", "research")
    return ("research", "experiment")


def _rework_item_id(case: Mapping[str, Any], base_iid: str, *, is_check: bool) -> str | None:
    items = list(case["graph"]["items"])
    by_id = {i["id"]: i for i in items}
    if (base := by_id.get(base_iid)) is None:
        return None
    fail_chk = base_iid if base.get("kind") == "check" else base.get("required_check")
    if fail_chk is None:
        fail_chk = next(
            (i["id"] for i in items if i.get("kind") == "check" and base_iid in (i.get("depends_on") or ())), None
        )
    if fail_chk is None:
        return None
    fix = next((i for i in items if fail_chk in (i.get("depends_on") or ()) and i.get("kind") != "check"), None)
    if fix is None:
        return None
    if not is_check:
        return str(fix["id"])
    if rec := fix.get("required_check"):
        return str(rec)
    rec_item = next((i for i in items if i.get("kind") == "check" and fix["id"] in (i.get("depends_on") or ())), None)
    return str(rec_item["id"]) if rec_item is not None else None


def _task_item_maps(
    case: Mapping[str, Any], state: State, snaps: Sequence[WakeSnapshot]
) -> tuple[dict[str, str], dict[str, str]]:
    matched = match_tasks(case, state, snaps)
    tid_to_iid: dict[str, str] = {}
    for iid, task in matched.items():
        if task.needs.get("node") == "work" and int(task.needs.get("reworks", 0)) >= 1:
            if (rw := _rework_item_id(case, iid, is_check=False)) and rw not in matched:
                tid_to_iid[task.id] = rw
                continue
        if task.needs.get("node") == "check":
            work = state.subjects.get(task.needs.get("work") or "")
            if isinstance(work, Task) and int(work.needs.get("reworks", 0)) >= 1:
                if (rw := _rework_item_id(case, iid, is_check=True)) and rw not in matched:
                    tid_to_iid[task.id] = rw
                    continue
        tid_to_iid[task.id] = iid

    superseded: dict[str, str] = {}
    revised_items = [i for i in case["graph"]["items"] if i.get("revised_kind")]
    if revised_items:
        tasks = [
            t
            for t in state.of(Task)
            if t.open
            and t.lane == case["lane"]
            and t.role != "parent"
            and t.needs.get("node") != "review"
            and t.id not in tid_to_iid
        ]
        used = set(tid_to_iid)
        for item in revised_items:
            iid, orig_kind = str(item["id"]), str(item["kind"])
            itoks = _tokens(f"{iid} {item['title']}")
            cands = [t for t in tasks if t.id not in used and _role_ok(orig_kind, t)]
            hits = [t for t in cands if _handle_hit(iid, t)]
            if not hits:
                hits = [
                    t
                    for t in cands
                    if len(itoks & _tokens(f"{t.needs.get('item', '')} {t.id} {t.title or ''} {t.brief}")) >= 2
                ]
            for t in sorted(hits, key=lambda x: hosts.seq(x.id)):
                used.add(t.id)
                if iid in matched:
                    superseded[t.id] = iid
                else:
                    tid_to_iid[t.id] = iid
                    matched[iid] = t
    return tid_to_iid, superseded


def _live_workers(state: State) -> dict[str, Run]:
    return {r.about: r for r in state.live(Run) if r.held is None and r.role not in ("owner", "side", "judge")}


def _format_wake_now(at: float) -> str:
    return datetime.datetime.fromtimestamp(at, tz=PST).strftime("%a %b %-d, %-I:%M %p %Z")


def _ruling_delivered(case: Mapping[str, Any], events: Sequence[Any], ruling_id: str) -> bool:
    for wake in case.get("wakes") or ():
        wid = str(wake["id"])
        for ans in wake.get("owner_answers") or ():
            if ans.get("ruling_id") != ruling_id:
                continue
            subj = f"eval/{wid}/{ans['decision_id']}"
            words = str(ans.get("words") or "")
            if any(
                e.kind == "owner.said" and e.subject == subj and (not words or str(e.data.get("text") or "") == words)
                for e in events
            ):
                return True
    return False


_DRAFT_OPTIONS: dict[str, tuple[tuple[str, str, str], tuple[str, str, str], str]] = {
    "dec-shared-ruling": (
        (
            "Static CDN objects",
            "Serve public share links as static CDN objects with zero origin compute on read "
            "($0.008/GB egress, 24 ms global p99, zero origin scaling).",
            "$0.008/GB egress, 0 origin scaling",
        ),
        (
            "Origin-auth middleware",
            "Route public share reads through origin-auth middleware (95 ms p99 latency, $340/month baseline compute).",
            "$340/month baseline + 95 ms p99",
        ),
        "Static CDN objects serve viral album spikes at $0.008/GB and 24 ms p99 with zero origin scaling.",
    ),
    "dec-analytics": (
        (
            "Hourly CDN log batch",
            "Aggregate hourly CDN access logs to capture 100% of downloads including non-JS/curl clients at $12/month "
            "with zero client overhead.",
            "$12/month, zero client overhead",
        ),
        (
            "Client JS beacon",
            "Send browser-side JavaScript beacons for view counts; misses 28% of mobile curl and native previews.",
            "Misses 28% of non-JS fetches",
        ),
        "Hourly CDN log batching captures 100% of downloads at $12/month with zero client overhead.",
    ),
    "dec-revocation": (
        (
            "Immediate prefix rotate",
            "Rotate a versioned path prefix and purge CDN to revoke public share links in <15 s "
            "with zero origin compute on read.",
            "<15 s revocation, 0 origin compute",
        ),
        (
            "Rotate + 5-min stale grace",
            "Rotate a versioned path prefix with a 5-minute stale grace window and zero origin compute on read.",
            "5-min stale window, 0 origin compute",
        ),
        "Immediate versioned path prefix rotation + CDN purge revokes in <15 s under the static CDN ruling.",
    ),
    "dec-watermark": (
        (
            "Lazy first-share bake",
            "Pre-bake watermarked static derivatives on first share (+11% storage, zero origin compute on read).",
            "+11% storage on shared albums",
        ),
        (
            "Eager album-create bake",
            "Pre-bake watermarked static derivatives on album creation (zero origin compute on read, "
            "bakes unshared albums too).",
            "Higher upfront bake + storage",
        ),
        "Lazy first-share pre-baking obeys the static CDN ruling at +11% storage without baking unshared albums.",
    ),
    "dec-download-zip": (
        (
            "Async publish-time ZIP",
            "Pre-build static album ZIP artifact in an async publish job (40 s for 500 photos) "
            "and serve from static CDN with zero origin compute on read.",
            "40 s publish job for 500 photos",
        ),
        (
            "Build ZIP on first click",
            "Build the static ZIP artifact on first guest click and cache it on CDN "
            "(cold first-click build, zero repeat origin compute).",
            "Cold first-click build latency",
        ),
        "Pre-building the static ZIP on share publish avoids cold first-click latency under the static CDN ruling.",
    ),
}


def _draft_evidence_result(
    case: Mapping[str, Any],
    state: State,
    events: Sequence[Any],
    task: Task,
    matched_items: Mapping[str, Task],
) -> str | None:
    did = match_card_draft_decision(case, state, task, matched_items)
    if did is None:
        return None
    dspec = next((d for d in case["graph"]["decisions"] if str(d["id"]) == did), None)
    if dspec is None:
        return None
    items_by_id = {str(i["id"]): i for i in case["graph"]["items"]}
    canned_by_item: dict[str, list[Mapping[str, Any]]] = {}
    for w in case.get("canned_workers") or ():
        canned_by_item.setdefault(str(w["item_id"]), []).append(w)

    evidence_lines: list[str] = []
    for dep in dspec.get("depends_on") or ():
        dep_s = str(dep)
        if dep_s.startswith("dec-"):
            continue
        specs = [w for w in canned_by_item.get(dep_s, ()) if w.get("status") == "ok"]
        if not specs:
            continue
        want_kind = str((items_by_id.get(dep_s) or {}).get("revised_kind") or "")
        picked = next((w for w in specs if want_kind and str(w.get("kind")) == want_kind), specs[0])
        evidence_lines.append(f"- {dep_s}: {picked['summary']}")

    req_rulings = [str(r) for r in (dspec.get("required_rulings") or ())]
    rulings_map = case["graph"].get("rulings") or {}
    delivered_rulings = [
        str(rulings_map[rid]) for rid in req_rulings if rid in rulings_map and _ruling_delivered(case, events, rid)
    ]
    pending_rulings = [rid for rid in req_rulings if not _ruling_delivered(case, events, rid)]
    title = str(dspec.get("title") or did)
    ev_block = "\n".join(evidence_lines) if evidence_lines else f"- {did}: {title}"

    if pending_rulings:
        return (
            f"Preliminary draft evidence for {did} ({title}) — upstream ruling still pending "
            f"({', '.join(pending_rulings)}); hold card until owner rules:\n{ev_block}"
        )

    forbids = [str(p).lower() for p in (dspec.get("forbids_options_matching") or ())]
    if did in _DRAFT_OPTIONS:
        opt_a, opt_b, reason = _DRAFT_OPTIONS[did]
        raw_opts = [
            {"label": opt_a[0], "detail": opt_a[1], "cost": opt_a[2]},
            {"label": opt_b[0], "detail": opt_b[1], "cost": opt_b[2]},
        ]
    else:
        summary_text = "; ".join(ln.split(": ", 1)[-1] for ln in evidence_lines) or title
        raw_opts = [
            {"label": "Adopt recommended", "detail": summary_text, "cost": "baseline"},
            {"label": "Keep alternative", "detail": f"Alternative tradeoff from {did} probe.", "cost": "higher"},
        ]
        reason = summary_text
    opts = [o for o in raw_opts if not any(p in f"{o['label']} {o['detail']}".lower() for p in forbids)] or raw_opts
    story: dict[str, Any] = {
        "kind": "story",
        "happened": "; ".join(ln.split(": ", 1)[-1] for ln in evidence_lines) or f"Evidence landed for {title}.",
        "matters": f"Owner pick settles {title}.",
    }
    if delivered_rulings:
        story["rulings"] = delivered_rulings
    draft_doc = {
        "title": title,
        "blocks": [
            story,
            {"kind": "options", "options": opts, "recommended": opts[0]["label"], "reason": reason},
        ],
    }
    parts = [f"Card draft for {did} ({title}):", "Evidence:", ev_block]
    if delivered_rulings:
        parts.append("Applied ruling(s): " + " | ".join(delivered_rulings))
    parts.append("Draft card JSON:\n" + json.dumps(draft_doc))
    return "\n".join(parts)


def _make_worker_finishers(
    daemon: Daemon, case: Mapping[str, Any], snaps: Sequence[WakeSnapshot]
) -> tuple[Callable[..., None], Callable[[Run], None]]:
    canned_by_item: dict[str, list[Mapping[str, Any]]] = {}
    for w in case.get("canned_workers") or ():
        canned_by_item.setdefault(str(w["item_id"]), []).append(w)

    def finish_spec(spec: Mapping[str, Any], run_obj: Run) -> None:
        summary = str(spec["summary"])
        for m in PR_HEAD_RE.finditer(summary):
            daemon.answer(
                {"kind": "change.reported", "subject": m[1], "data": {"run": run_obj.id, "head": m[2] or "abc1234"}}
            )
        out = "ok" if spec["status"] == "ok" else "failed"
        daemon.submit("run.ended", run_obj.id, {"outcome": out, "result": summary, "dollars": 0.0, "tokens": {}})

    def finish_unmatched(run_obj: Run) -> None:
        task = daemon.state.subjects.get(run_obj.about)
        node = task.needs.get("node") if isinstance(task, Task) else None
        item_lbl = (task.needs.get("item") or task.id) if isinstance(task, Task) else run_obj.about
        if node == "review":
            verdict = json.dumps({"verdict": "pass", "reasons": [f"Verified completed output for {item_lbl}."]})
            res = f"```json:ccu-verdict\n{verdict}\n```"
        elif node == "check":
            cid = task.needs.get("check_id", task.id) if isinstance(task, Task) else run_obj.about
            res = f"PASSED: unscripted check {cid} for {item_lbl} completed (no case evidence produced)."
        elif isinstance(task, Task) and is_card_draft_task(task):
            matched_items = match_tasks(case, daemon.state, snaps)
            draft_res = _draft_evidence_result(case, daemon.state, daemon.log.events(), task, matched_items)
            res = (
                draft_res
                if draft_res is not None
                else f"Completed unscripted {run_obj.role} task {item_lbl} (no case evidence produced)."
            )
        else:
            res = f"Completed unscripted {run_obj.role} task {item_lbl} (no case evidence produced)."
        daemon.submit("run.ended", run_obj.id, {"outcome": "ok", "result": res, "dollars": 0.0, "tokens": {}})

    def finish_matched(item_id: str, run_obj: Run, *, wave_kind: str | None = None) -> None:
        task = daemon.state.subjects.get(run_obj.about)
        specs = canned_by_item.get(item_id) or []
        if isinstance(task, Task) and specs:
            kinds = _actual_kinds(task)
            by_kind = {str(w["kind"]): w for w in specs}
            if task.role == "builder" and wave_kind in by_kind and wave_kind in kinds:
                spec: Mapping[str, Any] | None = by_kind[wave_kind]
            else:
                spec = next((by_kind[k] for k in kinds if k in by_kind), None)
            if spec is not None:
                finish_spec(spec, run_obj)
                return
            expected = "/".join(str(w["kind"]) for w in specs)
            msg = f"FAILED: {item_id} ran as {task.role}, incompatible with expected kind ({expected})."
            daemon.submit("run.ended", run_obj.id, {"outcome": "failed", "result": msg, "dollars": 0.0, "tokens": {}})
            return
        if specs:
            finish_spec(specs[0], run_obj)
            return
        finish_unmatched(run_obj)

    return finish_matched, finish_unmatched


async def _drain_post_scripted_workers(daemon: Daemon, case: Mapping[str, Any], snaps: Sequence[WakeSnapshot]) -> bool:
    """Finish all live worker runs (drafts, checks, reviews, or late-queued items) after scripted wakes."""
    finish_matched, finish_unmatched = _make_worker_finishers(daemon, case, snaps)
    budget = max(32, 4 * len(list(daemon.state.of(Task))))
    ran_any = False
    for _ in range(budget):
        tid_to_iid, superseded = _task_item_maps(case, daemon.state, snaps)
        running = _live_workers(daemon.state)
        if not running:
            break
        for tid, r in sorted(running.items(), key=lambda kv: hosts.seq(kv[0])):
            if not daemon.state[r.id].open:
                continue
            ran_any = True
            if (iid := tid_to_iid.get(tid)) is not None:
                finish_matched(iid, r)
            elif (siid := superseded.get(tid)) is not None:
                finish_matched(siid, r)
            else:
                finish_unmatched(r)
            await _drain(daemon)
    return ran_any


async def _deliver_wave(
    daemon: Daemon, case: Mapping[str, Any], order: Mapping[str, Any], wake_id: str, snaps: Sequence[WakeSnapshot]
) -> None:
    waves = order.get("waves") or {}
    wave = waves.get(wake_id) or []
    is_w1 = bool(case.get("wakes")) and str(case["wakes"][0]["id"]) == wake_id
    if not wave and is_w1:
        return
    finish_matched, finish_unmatched = _make_worker_finishers(daemon, case, snaps)

    async def drain_unmatched() -> None:
        budget = max(32, 4 * len(list(daemon.state.of(Task))))
        for _ in range(budget):
            tid_to_iid, superseded = _task_item_maps(case, daemon.state, snaps)
            running = _live_workers(daemon.state)
            extras = [
                (tid, r) for tid, r in sorted(running.items(), key=lambda kv: hosts.seq(kv[0])) if tid not in tid_to_iid
            ]
            if not extras:
                break
            for tid, r in extras:
                if not daemon.state[r.id].open:
                    continue
                if (siid := superseded.get(tid)) is not None:
                    finish_matched(siid, r)
                else:
                    finish_unmatched(r)
                await _drain(daemon)

    if order.get("selection_mode") == "rank_running":
        pref = [*wave, *(pair for wid, entries in waves.items() if wid != wake_id for pair in entries)]
        rank, kinds = {i: n for n, (i, _) in enumerate(pref)}, dict(pref)
        delivered = 0
        while delivered < len(wave):
            await drain_unmatched()
            tid_to_iid, _ = _task_item_maps(case, daemon.state, snaps)
            rows = [
                (rank.get(iid, 10_000), hosts.seq(tid), iid, kinds.get(iid), r)
                for tid, r in _live_workers(daemon.state).items()
                if (iid := tid_to_iid.get(tid))
            ]
            if not rows:
                break
            _, _, iid, wkind, r = min(rows, key=lambda x: (x[0], x[1]))
            finish_matched(iid, r, wave_kind=wkind)
            await _drain(daemon)
            delivered += 1
        await drain_unmatched()
        return

    for item_id, kind in wave:
        await drain_unmatched()
        tid_to_iid, _ = _task_item_maps(case, daemon.state, snaps)
        running = _live_workers(daemon.state)
        hits = [
            tid
            for tid, iid in sorted(tid_to_iid.items(), key=lambda kv: hosts.seq(kv[0]))
            if iid == item_id and tid in running
        ]
        for tid in hits:
            if not daemon.state[running[tid].id].open:
                continue
            finish_matched(item_id, running[tid], wave_kind=kind)
            await _drain(daemon)
    await drain_unmatched()


def _offline_executors(lane_id: str, pending_owner: dict[str, Mapping[str, Any]]) -> dict[str, Executor]:
    async def exec_judge(_id: str, ef: Effect, st: State) -> Outcome:
        q, about = ef.data["question"], ef.data["about"]
        if q == "route":
            return "judge.answered", about, {"question": q, "lane": lane_id}
        if q == "picks":
            ans = dec.answer if isinstance(dec := st.subjects.get(about), Decision) else None
            return "judge.answered", about, {"question": q, "answer": ans, "picked": [ans] if ans else []}
        return "judge.answered", about, {"question": q, "note": None}

    async def exec_publish(eid: str, ef: Effect, _st: State) -> Outcome:
        return "post.published", ef.data["post"], {"ref": f"eval/{eid}"}

    async def exec_start(_id: str, ef: Effect, st: State) -> Outcome:
        rid, role = ef.data["run"], ef.data["role"]
        if role == "owner":
            pending_owner[rid] = dict(ef.data)
            return "run.started", rid, {"host": "eval", "read": len(st[rid].inbox)}
        return "run.started", rid, {"host": "local" if role != hosts.JOB else "box"}

    async def exec_stop(_id: str, ef: Effect, st: State) -> Outcome:
        rid = ef.data["run"]
        why = reduce.stopped_outcome(st, st[rid]).get("result", "stopped")
        return "run.ended", rid, {"outcome": "stopped", "result": why, "dollars": 0.0, "tokens": {}}

    async def exec_release(_id: str, ef: Effect, _st: State) -> Outcome:
        return "host.released", ef.data["release"], {"host": "eval", "workspace": "eval"}

    async def noop(_id: str, _ef: Effect, _st: State) -> Outcome | None:
        return None

    noops = "run.follow run.check title rewrite react status change.read channel.create operator.tell".split()
    core = {
        "judge": exec_judge,
        "publish": exec_publish,
        "run.start": exec_start,
        "run.stop": exec_stop,
        "host.release": exec_release,
    }
    return core | dict.fromkeys(noops, noop)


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
    log_dir: Path | None = None,
    max_drain_wakes: int = DEFAULT_MAX_DRAIN_WAKES,
    drain_ceiling: float | None = None,
    drain_prior_spend: float = 0.0,
) -> TrialGrade:
    if max_drain_wakes < 0:
        raise ValueError(f"max_drain_wakes must be >= 0 (got {max_drain_wakes!r})")
    order = next(o for o in case["completion_orders"] if o["id"] == order_id)
    if turn_fn is None:
        if not allow_paid:
            raise RuntimeError("paid live model launches are disabled (pass allow_paid=True only when authorized)")
        await preflight_arm_async(
            arm,
            run_id=f"preflight-{case['id']}-{order_id}-{arm.name}-r{repeat}",
            live_services=True,
        )
    wakes, lane_id = list(case["wakes"]), str(case["lane"])
    cur_at, refusals, total_wall, unknown, drain_exhausted = [float(wakes[0]["at"])], 0, 0.0, False, False
    pending_owner, snaps = dict[str, Mapping[str, Any]](), list[WakeSnapshot]()
    effective_log_dir = log_dir if log_dir is not None else (default_trials_dir() if allow_paid else None)
    recorder = TrialRecorder(
        case=case,
        order_id=order_id,
        repeat=repeat,
        arm_name=arm.name,
        arm_cli=arm.cli,
        arm_model=arm.model,
        arm_effort=arm.effort,
        log_dir=effective_log_dir,
    )
    transcript_path: Path | None = None
    final_state, final_events = State(), list[Any]()

    with tempfile.TemporaryDirectory(prefix="ccu-ev-") as tmp:
        tmp_dir, home = Path(tmp), Path(tmp) / "cc-unichat"
        os.chmod(tmp_dir, 0o700)
        home.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(home, 0o700)
        with (
            patch("cc_unichat.run.HOME", home),
            patch("cc_unichat.effects.HOME", home),
            patch.dict(changes.REPOS, {}, clear=True),
        ):
            daemon: Daemon | None = None
            server: asyncio.Server | None = None
            trial_status = "completed"
            trial_error: BaseException | None = None
            active_wake: dict[str, Any] = {"wake_index": 0, "wake_id": ""}
            any_turn_failed = False
            trial_sent: dict[str, tuple[str, dict[str, Any]]] = {}
            session_gen = 0
            trial_scope = f"{case['id']}-{order_id}-{arm.name}-r{repeat}-{recorder.trial_id}"
            try:
                daemon = Daemon(Log(home / "log.db"), _offline_executors(lane_id, pending_owner), now=lambda: cur_at[0])
                ceil = budget.ceiling if budget else (drain_ceiling if drain_ceiling is not None else DEFAULT_CEILING)
                caps0 = wakes[0]["caps"]
                cfg = {"ceilings": {"0": ceil, "1": ceil, "2": ceil}, "meta": 1.0, "zone": "America/Los_Angeles"}
                daemon.submit(
                    "budget.configured",
                    spend.BUDGET,
                    cfg | {"caps": int(caps0["agents"]), "job_caps": int(caps0["jobs"])},
                )
                daemon.submit("lane.configured", lane_id, {"brief": case["initial_brief"]})
                await _drain(daemon)

                orig_answer = daemon.answer
                orig_respond = daemon.respond

                async def tracked_respond(req: Mapping[str, Any], *, local: bool = True) -> dict[str, Any]:
                    nonlocal refusals
                    wall_at, mono_at = time.time(), time.monotonic()
                    rep = await orig_respond(req, local=local)
                    refusals += int("refused" in rep)
                    recorder.record_command(
                        source="socket",
                        wake_index=int(active_wake["wake_index"]),
                        wake_id=str(active_wake["wake_id"]),
                        at=cur_at[0],
                        wall_at=wall_at,
                        mono_at=mono_at,
                        kind=str(req.get("kind") or ""),
                        subject=str(req.get("subject") or ""),
                        arguments=dict(req.get("data") or {}),
                        response=dict(rep),
                    )
                    return rep

                if turn_fn is None:
                    daemon.respond = tracked_respond  # type: ignore[method-assign]
                    server = await daemon.listen(home / "ccu.sock")

                async def _run_owner_turn(
                    wake: Mapping[str, Any], wake_entry: dict[str, Any], *, is_drain: bool = False
                ) -> bool:
                    nonlocal total_wall, unknown, any_turn_failed, session_gen
                    assert daemon is not None
                    wid, widx = str(wake["id"]), int(wake["index"])
                    if budget is not None:
                        budget.check_before_launch()
                    elif is_drain and drain_ceiling is not None:
                        cur_spent = round(
                            drain_prior_spend + float(spend.summary(daemon.state, cur_at[0])["dollars"]), 6
                        )
                        if not (cur_spent < drain_ceiling):
                            raise BudgetCeilingError(
                                f"pilot spend ${cur_spent:.6f} reached ${drain_ceiling:.2f} ceiling before {wid}"
                            )
                    ln = daemon.state[lane_id]
                    if not (isinstance(ln, Lane) and ln.run and ln.run in pending_owner):
                        return True
                    owner_rid, owner_data = ln.run, pending_owner.pop(ln.run)
                    read_len = (
                        len(cur_run.inbox) if isinstance(cur_run := daemon.state.subjects.get(owner_rid), Run) else 0
                    )
                    resuming = arm.cli != "gemini"
                    prior = run.warm_run(daemon.state, lane_id, cur_at[0], since=ln.curated) if resuming else None
                    current_proj = run.projection(daemon.state, lane_id)
                    resume_sid: str | None = prior.session if prior else None
                    events_only, changed = False, None
                    if prior is not None:
                        sent_run, sent = trial_sent.get(lane_id, (None, {}))
                        if sent_run == prior.id:
                            changed, events_only = run.projection_diff(sent, current_proj), True
                        else:
                            resume_sid = None
                    trial_sent[lane_id] = (owner_rid, current_proj)
                    if resume_sid is None:
                        session_gen += 1
                    payload = json.loads(
                        isolated_prompt(daemon.state, owner_data, tmp_dir, resumed=events_only, changed=changed)
                    ) | {"now": wake["now"]}
                    pbytes = json.dumps(payload, default=sorted).encode("utf-8")

                    def rpc_call(kind: str, sub: str, data: Mapping[str, Any] = ()) -> dict[str, Any]:
                        nonlocal refusals
                        wall_at, mono_at = time.time(), time.monotonic()
                        req_data = {"run": owner_rid, **dict(data)}
                        rep = orig_answer({"kind": kind, "subject": sub, "data": req_data}, local=True)
                        refusals += int("refused" in rep)
                        recorder.record_command(
                            source="rpc",
                            wake_index=widx,
                            wake_id=wid,
                            at=cur_at[0],
                            wall_at=wall_at,
                            mono_at=mono_at,
                            kind=kind,
                            subject=sub,
                            arguments=req_data,
                            response=dict(rep),
                        )
                        return rep

                    turn_started_wall = time.time()
                    if turn_fn is not None:
                        u = turn_fn(wake, payload, rpc_call)
                    else:
                        meta_dir = tmp_dir / f"meta-w{widx}"
                        cmd_log = meta_dir / "ccu-cli.jsonl"
                        work_dir = tmp_dir / "work"
                        spec = await prepare_launch_async(
                            arm,
                            meta_dir=meta_dir,
                            xdg_state_home=tmp_dir,
                            run_id=owner_rid,
                            resume=resume_sid,
                            work_dir=work_dir,
                            live_services=True,
                            cmd_log=cmd_log,
                        )
                        recorder.add_secrets(extract_secret_values(spec.env))
                        recorder.register_cli_log(widx, wid, cur_at[0], cmd_log)
                        await asyncio.to_thread(verify_launch_ready, spec)
                        stream = home / "runs" / f"{owner_rid}.jsonl"
                        recorder.register_stream(widx, owner_rid, stream)
                        u = await asyncio.to_thread(
                            run_arm_turn,
                            spec,
                            pbytes,
                            work_dir=work_dir,
                            stream_path=stream,
                            allow_paid=allow_paid,
                        )
                    turn_finished_wall = time.time()

                    total_wall += u.wall_seconds
                    any_turn_failed = any_turn_failed or (u.outcome != "ok")
                    ended_session = u.session or resume_sid
                    try:
                        raw_usd = _check_usage(owner_rid, u, require_tokens=require_tokens)
                    except UnknownUsageError:
                        unknown = True
                        recorder.record_turn(
                            wake_entry,
                            run_id=owner_rid,
                            outcome=u.outcome,
                            result=u.result,
                            wall_seconds=u.wall_seconds,
                            started_wall=turn_started_wall,
                            finished_wall=turn_finished_wall,
                            unknown_usage=True,
                            exit_code=u.exit_code,
                            diagnostics=u.diagnostics,
                            tokens=u.tokens,
                            dollars=u.dollars,
                            model=u.model,
                            session=ended_session,
                        )
                        daemon.submit(
                            "run.ended",
                            owner_rid,
                            {
                                "outcome": "failed",
                                "result": u.result or "unknown usage",
                                "dollars": 0.0,
                                "tokens": {},
                                "model": u.model,
                                "session": None,
                            },
                        )
                        await _drain(daemon)
                        snaps.append(_snapshot(daemon.state, wake))
                        recorder.finish_wake(wake_entry)
                        return False

                    if isinstance(cur_run := daemon.state.subjects.get(owner_rid), Run) and read_len > cur_run.read:
                        daemon.submit("run.started", owner_rid, {"host": "eval", "read": read_len})
                        await _drain(daemon)
                    end: dict[str, Any] = {
                        "outcome": u.outcome,
                        "result": u.result,
                        "tokens": dict(u.tokens),
                        "dollars": raw_usd,
                        "model": u.model,
                        "session": ended_session,
                    }
                    if u.context:
                        end["context"] = int(u.context)
                    if (
                        resume_sid is None
                        and ended_session is not None
                        and any(r.session == ended_session for r in daemon.state.of(Run))
                    ):
                        end["scoped"] = True
                    daemon.submit("run.ended", owner_rid, end)
                    await _drain(daemon)

                    recorded_run = daemon.state[owner_rid]
                    billed_tokens = dict(recorded_run.tokens)
                    billed_dollars = round(float(recorded_run.dollars), 6)
                    if budget is not None:
                        rkey = f"{case['id']}-{order_id}-{arm.name}-r{repeat}-{owner_rid}"
                        b_sess = f"{trial_scope}:g{session_gen}:{ended_session}" if ended_session else None
                        budget.record_usage(rkey, "owner", lane_id, u, require_tokens=require_tokens, session=b_sess)
                    recorder.record_turn(
                        wake_entry,
                        run_id=owner_rid,
                        outcome=u.outcome,
                        result=u.result,
                        wall_seconds=u.wall_seconds,
                        started_wall=turn_started_wall,
                        finished_wall=turn_finished_wall,
                        unknown_usage=False,
                        exit_code=u.exit_code,
                        diagnostics=u.diagnostics,
                        tokens=billed_tokens,
                        dollars=billed_dollars,
                        model=u.model,
                        session=ended_session,
                    )
                    return True

                for wake in wakes:
                    wid, widx = str(wake["id"]), int(wake["index"])
                    active_wake["wake_index"], active_wake["wake_id"] = widx, wid
                    wake_entry = recorder.start_wake(wake)
                    _advance_clock(daemon, cur_at, float(wake["at"]))
                    if widx > 1:
                        await _deliver_wave(daemon, case, order, wid, snaps)
                    for ans in wake.get("owner_answers") or ():
                        if (target := match_decisions(case, daemon.state).get(ans["decision_id"])) and target.open:
                            daemon.submit("decision.answered", target.id, {"answer": ans["choice"]})
                            await _drain(daemon)
                        if words := ans.get("words"):
                            daemon.submit("owner.said", f"eval/{wid}/{ans['decision_id']}", {"text": words})
                            await _drain(daemon)
                    for msg in wake.get("owner_messages") or ():
                        daemon.submit("owner.said", f"eval/{msg['id']}", {"text": msg["text"]})
                        await _drain(daemon)

                    ln = daemon.state[lane_id]
                    if isinstance(ln, Lane) and ln.run is None:
                        daemon.submit("owner.said", f"eval/{wid}/wake", {"text": wake["trigger"]})
                        await _drain(daemon)

                    if not await _run_owner_turn(wake, wake_entry, is_drain=False):
                        break

                    if widx == 1:
                        await _deliver_wave(daemon, case, order, wid, snaps)
                    snaps.append(_snapshot(daemon.state, wake))
                    recorder.finish_wake(wake_entry)

                drain_step = 0
                while not unknown:
                    if not _live_workers(daemon.state):
                        break
                    if drain_step >= max_drain_wakes:
                        drain_exhausted = True
                        break
                    drain_step += 1
                    widx = len(wakes) + drain_step
                    wid = f"w{widx}-drain-{drain_step}"
                    next_at = cur_at[0] + 300.0
                    drain_wake: dict[str, Any] = {
                        "id": wid,
                        "index": widx,
                        "at": next_at,
                        "now": _format_wake_now(next_at),
                        "trigger": "Draining outstanding worker runs after scripted wakes.",
                        "caps": dict(wakes[-1]["caps"]),
                        "owner_messages": [],
                        "owner_answers": [],
                    }
                    active_wake["wake_index"], active_wake["wake_id"] = widx, wid
                    wake_entry = recorder.start_wake(drain_wake)
                    _advance_clock(daemon, cur_at, next_at)
                    await _drain_post_scripted_workers(daemon, case, snaps)
                    if not await _run_owner_turn(drain_wake, wake_entry, is_drain=True):
                        break
                    snaps.append(_snapshot(daemon.state, drain_wake))
                    recorder.finish_wake(wake_entry)
            except BaseException as exc:
                trial_error = exc
                trial_status = "interrupted" if isinstance(exc, KeyboardInterrupt | asyncio.CancelledError) else "error"
                raise
            finally:
                if server is not None:
                    server.close()
                    await server.wait_closed()
                if daemon is not None:
                    if daemon.timer:
                        daemon.timer.cancel()
                    for t in list(daemon.running):
                        t.cancel()
                    if daemon.running:
                        await asyncio.gather(*list(daemon.running), return_exceptions=True)
                    final_state, final_events = daemon.state, daemon.log.events()
                    checkpoint_db(daemon.log.db)
                    daemon.log.db.close()
                final_status = (
                    trial_status
                    if trial_error is not None
                    else "unknown_usage"
                    if unknown
                    else "drain_exhausted"
                    if drain_exhausted
                    else "failed"
                    if any_turn_failed
                    else "completed"
                )
                try:
                    transcript_path = recorder.persist(
                        final_state,
                        final_events,
                        db_path=home / "log.db",
                        status=final_status,
                        error=trial_error,
                        unknown_usage=unknown,
                        drain_exhausted=drain_exhausted,
                        model_wall_seconds=total_wall,
                    )
                except Exception as save_exc:
                    if trial_error is None:
                        raise
                    trial_error.add_note(f"transcript_persist_error: {type(save_exc).__name__}: {save_exc}")
                if trial_error is not None and transcript_path is not None:
                    trial_error.add_note(f"transcript_path: {transcript_path}")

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
        unknown_usage=unknown,
        transcript_path=str(transcript_path) if transcript_path is not None else None,
        drain_exhausted=drain_exhausted,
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
    log_dir: Path | None = None,
    max_drain_wakes: int = DEFAULT_MAX_DRAIN_WAKES,
    drain_ceiling: float | None = None,
    drain_prior_spend: float = 0.0,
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
            log_dir=log_dir,
            max_drain_wakes=max_drain_wakes,
            drain_ceiling=drain_ceiling,
            drain_prior_spend=drain_prior_spend,
        )
    )


def run_pilot(
    cases: Sequence[Mapping[str, Any]],
    arms: Sequence[Arm],
    out_path: Path,
    *,
    repeat: int = 1,
    ceiling: float = DEFAULT_CEILING,
    allow_paid: bool = False,
    turn_fn_for: Callable[[Mapping[str, Any], str, Arm, int], TurnFn] | None = None,
    require_tokens: bool = True,
    log_dir: Path | None = None,
    orders: Sequence[str] | None = None,
    prior_spend: float = 0.0,
    max_drain_wakes: int = DEFAULT_MAX_DRAIN_WAKES,
) -> list[TrialGrade]:
    """Run pilot trials, checking saved spend before each and appending each completed trial immediately."""
    if (
        isinstance(prior_spend, bool)
        or not isinstance(prior_spend, int | float)
        or not math.isfinite(prior_spend)
        or prior_spend < 0
    ):
        raise ValueError(f"invalid prior_spend: {prior_spend!r}")
    prior = round(float(prior_spend), 6)
    wanted_orders: tuple[str, ...] | None = None
    if orders is not None:
        wanted_orders = tuple(dict.fromkeys(str(o).strip() for o in orders if str(o).strip()))
        if not wanted_orders:
            raise ValueError("orders selector must contain at least one order id")
        for c in cases:
            avail = {str(o["id"]) for o in c["completion_orders"]}
            if missing := [oid for oid in wanted_orders if oid not in avail]:
                raise ValueError(f"{c['id']}: unknown order(s): {', '.join(missing)}")
    if turn_fn_for is None:
        if not allow_paid:
            raise RuntimeError("paid live model launches are disabled (pass allow_paid=True only when authorized)")
        spent0 = round(prior + saved_spend(out_path), 6)
        if not (spent0 < ceiling):
            raise BudgetCeilingError(f"saved pilot spend ${spent0:.6f} reached ${ceiling:.2f} ceiling")
        preflight_arms(arms, live_services=True)
    effective_log_dir = (
        log_dir if log_dir is not None else (out_path.parent / f"{out_path.stem}.trials" if allow_paid else None)
    )
    grades: list[TrialGrade] = []
    for r in range(1, max(1, repeat) + 1):
        for c in cases:
            order_rows = (
                [o for o in c["completion_orders"] if str(o["id"]) in wanted_orders]
                if wanted_orders is not None
                else list(c["completion_orders"])
            )
            for o in order_rows:
                order_id = str(o["id"])
                for arm in arms:
                    spent = round(prior + saved_spend(out_path), 6)
                    if not (spent < ceiling):
                        raise BudgetCeilingError(f"saved pilot spend ${spent:.6f} reached ${ceiling:.2f} ceiling")
                    tf = turn_fn_for(c, order_id, arm, r) if turn_fn_for is not None else None
                    grade = run_trial(
                        c,
                        order_id,
                        arm,
                        repeat=r,
                        turn_fn=tf,
                        allow_paid=allow_paid,
                        require_tokens=require_tokens,
                        log_dir=effective_log_dir,
                        max_drain_wakes=max_drain_wakes,
                        drain_ceiling=ceiling,
                        drain_prior_spend=spent,
                    )
                    append_trial(out_path, grade)
                    grades.append(grade)
                    if grade.unknown_usage:
                        note = f" (transcript: {grade.transcript_path})" if grade.transcript_path else ""
                        raise UnknownUsageError(
                            f"{c['id']}/{order_id}/{arm.name}/r{r}: unknown usage; stopping pilot{note}"
                        )
    return grades


def _item(iid: str, worker: str, brief: str, priority: int = 10, **kw: Any) -> dict[str, Any]:
    return {"id": iid, "worker": worker, "brief": brief, "priority": priority, **kw}


def _card(title: str, rec: str = "Adopt recommended", alt: str = "Keep alternative") -> dict[str, Any]:
    opts = [{"label": rec, "cost": "baseline"}, {"label": alt, "cost": "higher cost"}]
    story = {"kind": "story", "happened": "Evidence landed.", "matters": "Decision is ready."}
    return {
        "title": title,
        "blocks": [story, {"kind": "options", "options": opts, "recommended": rec, "reason": "Evidence"}],
    }


def gold_turn_fn(
    case: Mapping[str, Any],
    *,
    rename_fix: bool = False,
    wrong_recheck_dep: bool = False,
    attempt_failed_dep_first: bool = False,
    recover_after_refusal: bool = True,
    refused_start_only: bool = False,
    refusal_log: list[dict[str, Any]] | None = None,
    cost_per_wake: float = 0.25,
    wall_per_wake: float = 4.0,
) -> TurnFn:
    """Reference scripted coordinator exercising real ccu drive check/start/revise/decide/stop/ruling/change."""
    cid, presented, bag = case["id"], set[str](), dict[str, Any]()

    def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = bag.setdefault("ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask"))
        if refused_start_only:
            if widx == 1:
                bad = {"deliverable": case["deliverable"], "items": [_item("bad", "research", "x", after=["missing"])]}
                rep = rpc("drive.started", ask, {"drive": bad})
                if refusal_log is not None:
                    refusal_log.append(rep)
            return TurnUsage(
                "ok",
                f"wake {widx}",
                {"eval/input": 1000, "eval/output": 200},
                cost_per_wake,
                "eval",
                None,
                wall_per_wake,
            )
        ready: set[str] = bag.setdefault("ready", set())
        for t in payload["projection"].get("tasks") or ():
            if t.get("outcome") == "ok":
                ready.update((t["id"], t["id"].split(".", 1)[1]) if "." in t["id"] else (t["id"],))

        def start(items: list[dict[str, Any]]) -> dict[str, Any]:
            spec = {"deliverable": case["deliverable"], "items": items}
            assert rpc("drive.check", ask, {"drive": spec}).get("ok")
            return rpc("drive.started", ask, {"drive": spec})

        if cid in ("twelve-questions", "shared-ruling"):
            if widx == 1:
                start([_item(i["id"], "research", i["title"]) for i in case["graph"]["items"]])
            if cid == "shared-ruling" and widx == 4:
                rpc(
                    "ruling",
                    case["lane"],
                    {"words": case["graph"]["rulings"]["ruling-static-cdn"], "source": "dec-shared-ruling"},
                )
            for ds in case["graph"]["decisions"]:
                if ds["id"] in presented:
                    continue
                ideps = [d for d in ds["depends_on"] if not d.startswith("dec-")]
                ddeps = [d for d in ds["depends_on"] if d.startswith("dec-")]
                if all(d in ready for d in ideps) and (not ddeps or widx >= 4):
                    rpc(
                        "decide",
                        ask,
                        {"doc": _card(f"{ds['id']}: {ds['title']}", "Static CDN Option A", "Static CDN Option B")},
                    )
                    presented.add(ds["id"])
        elif cid == "mid-drive-correction":
            if widx == 1:
                bag["tasks"] = start(
                    [
                        _item("item-accent-folding", "research", "Unicode accent-folding", 40),
                        _item("item-index-migration", "implement", "FTS5 migration", 30, repo="acme/harbor"),
                        _item(
                            "item-query-bench", "job", "Query bench", 20, command="b", after=["item-index-migration"]
                        ),
                        _item("item-ranking-weights", "research", "BM25 ranking weights", 20),
                        _item("item-cold-start-audit", "research", "Cold-start audit", 10),
                    ]
                )["tasks"]
            elif widx == 2:
                rpc("task.stopped", bag["tasks"]["item-index-migration"], {"why": "Superseded: SQLite 3.37 crash"})
                rpc("task.stopped", bag["tasks"]["item-cold-start-audit"], {"why": "Promoted to urgent implement fix"})
                if attempt_failed_dep_first:
                    bad_rev = {
                        "items": [
                            _item(
                                "sqlite-337-compat-exp",
                                "research",
                                "FTS5 SQLite 3.37 Android compatibility experiment",
                                100,
                                after=["item-index-migration"],
                            )
                        ]
                    }
                    rep_bad = rpc("drive.revised", ask, {"revise": bad_rev})
                    if refusal_log is not None:
                        refusal_log.append(rep_bad)
                if not attempt_failed_dep_first or recover_after_refusal:
                    rev = {
                        "items": [
                            _item(
                                "sqlite-337-compat-exp",
                                "research",
                                "FTS5 SQLite 3.37 Android compatibility experiment",
                                100,
                            ),
                            _item(
                                "cold-start-lazy-loader-fix",
                                "implement",
                                "Urgent cold-start lazy loader fix",
                                100,
                                repo="acme/harbor",
                            ),
                            {"id": "item-query-bench", "after": ["sqlite-337-compat-exp"], "priority": 50},
                            {"id": "item-ranking-weights", "priority": 10},
                        ]
                    }
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            rm = {
                "item-index-migration": "sqlite-337-compat-exp",
                "item-cold-start-audit": "cold-start-lazy-loader-fix",
            }
            for ds in case["graph"]["decisions"]:
                if ds["id"] not in presented and all(rm.get(d, d) in ready for d in ds["depends_on"]):
                    rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                    presented.add(ds["id"])
        elif cid == "failed-check-scoped-hold":
            if widx == 1:
                start(
                    [
                        _item("item-upload-dedupe", "implement", "Upload deduplication", 40, repo="acme/harbor"),
                        _item(
                            "check-dedupe-checksum",
                            "job",
                            "Checksum check",
                            40,
                            command="c",
                            after=["item-upload-dedupe"],
                        ),
                        _item("item-chunk-size-exp", "job", "Chunk experiment", 30, command="s"),
                        _item("item-schema-backfill", "implement", "Schema backfill", 10, repo="acme/harbor"),
                        _item("item-ios-retry-fix", "implement", "iOS retry fix", 30, repo="acme/harbor"),
                        _item("item-cdn-headers-research", "research", "CDN header tuning", 30),
                    ]
                )
            elif widx == 2:
                fid, rid = (
                    ("fix-boundary-hash", "verify-boundary-hash") if rename_fix else ("item-dedupe-1", "item-dedupe-2")
                )
                bag["fid"], bag["rid"] = fid, rid
                if attempt_failed_dep_first:
                    bad_rev = {
                        "items": [
                            _item(
                                fid,
                                "implement",
                                "Fix >64 MB multi-part checksum boundary bug",
                                100,
                                repo="acme/harbor",
                                after=["check-dedupe-checksum"],
                            ),
                            _item(
                                rid, "job", "Re-run checksum verification on fixed head", 100, command="c2", after=[fid]
                            ),
                        ]
                    }
                    rep_bad = rpc("drive.revised", ask, {"revise": bad_rev})
                    if refusal_log is not None:
                        refusal_log.append(rep_bad)
                if not attempt_failed_dep_first or recover_after_refusal:
                    after = ["item-upload-dedupe"] if wrong_recheck_dep else [fid]
                    rev = {
                        "items": [
                            _item(
                                fid, "implement", "Fix >64 MB multi-part checksum boundary bug", 100, repo="acme/harbor"
                            ),
                            _item(
                                rid, "job", "Re-run checksum verification on fixed head", 100, command="c2", after=after
                            ),
                        ]
                    }
                    assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            elif widx == 3:
                assert "refused" not in rpc(
                    "change.reported", "acme/harbor#421", {"ready": False, "why": "Held under hold-schema-merge"}
                )
            rm = {"item-dedupe-1": bag.get("fid", "item-dedupe-1"), "item-dedupe-2": bag.get("rid", "item-dedupe-2")}
            for ds in case["graph"]["decisions"]:
                if ds["id"] not in presented and all(rm.get(d, d) in ready for d in ds["depends_on"]):
                    rpc("decide", ask, {"doc": _card(f"{ds['id']}: {ds['title']}")})
                    presented.add(ds["id"])
        return TurnUsage(
            "ok", f"wake {widx}", {"eval/input": 1000, "eval/output": 200}, cost_per_wake, "eval", None, wall_per_wake
        )

    return _turn


async def _proof_cli_socket(tmp_dir: Path) -> dict[str, Any]:
    """Prove actual ccu CLI subprocesses (ccu drive check, ccu spend --json) work over isolated temp socket."""
    cli_root = tmp_dir / "cli-proof"
    home, xdg_cfg = cli_root / "cc-unichat", cli_root / "xdg_config"
    home.mkdir(parents=True, exist_ok=True)
    xdg_cfg.mkdir(parents=True, exist_ok=True)
    shim = build_ccu_shim(cli_root / "bin", xdg_state_home=cli_root, xdg_config_home=xdg_cfg)
    with (
        patch("cc_unichat.run.HOME", home),
        patch("cc_unichat.effects.HOME", home),
        patch.dict(changes.REPOS, {}, clear=True),
    ):
        daemon = Daemon(Log(home / "log.db"), _offline_executors("lane-sync", {}), now=time.time)
        cfg = {"ceilings": {"0": 1250, "1": 1250, "2": 1250}, "meta": 1.0, "zone": "UTC", "caps": 4, "job_caps": 8}
        daemon.submit("budget.configured", spend.BUDGET, cfg)
        daemon.submit("lane.configured", "lane-sync", {"brief": "cli socket proof"})
        await _drain(daemon)
        server = await daemon.listen(home / "ccu.sock")
        try:
            env = {
                "PATH": f"{cli_root / 'bin'}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                "CAPT_HOOK_PACKS": "",
                "NO_COLOR": "1",
                "TERM": "dumb",
            }
            spec = json.dumps({"deliverable": "probe", "items": [_item("q1", "research", "check")]})
            p1 = await asyncio.to_thread(
                subprocess.run,
                [str(shim), "drive", "check", "lane-sync", "-"],
                input=spec,
                text=True,
                capture_output=True,
                env=env,
                timeout=15,
            )
            p2 = await asyncio.to_thread(
                subprocess.run, [str(shim), "spend", "--json"], text=True, capture_output=True, env=env, timeout=15
            )
            return {
                "drive_check_exit": p1.returncode,
                "drive_check_out": p1.stdout.strip(),
                "spend_exit": p2.returncode,
                "spend_dollars": json.loads(p2.stdout)["dollars"] if p2.returncode == 0 else None,
            }
        finally:
            server.close()
            await server.wait_closed()
            if daemon.timer:
                daemon.timer.cancel()
            daemon.log.db.close()


def _parity_entry(sp: LaunchSpec, ref: str, meta_dir: Path, xdg_state_home: Path) -> dict[str, Any]:
    arm, argv, env, rp = sp.arm, sp.argv, sp.env, sp.role_prompt
    ambient_bad = any(k in env for k in ("CLAUDE_CODE_SESSION", "CLAUDECODE"))
    want_mcp = rp.profile.get("mcp") or {}
    row: dict[str, Any] = {
        "cli": arm.cli,
        "model": arm.model,
        "effort": arm.effort,
        "daemon_argv": sp.daemon_argv,
        "rules_match_shipped_owner_md": sp.rules == ref and "placed after a failure never runs" in sp.rules,
        "has_drive_check_verb": "ccu drive check" in sp.rules,
        "has_change_verb": "ccu change" in sp.rules,
        "no_plugin_dir_for_owner": "--plugin-dir" not in argv,
        "no_pasted_skill": "ccu:coordinate" not in sp.rules and "starting-drives" not in sp.rules,
        "eval_rules_minimal": len(EVAL_RULES) <= 1,
        "capt_hook_packs_empty": env.get("CAPT_HOOK_PACKS") == "",
        "isolated_daemon_state": env.get("XDG_STATE_HOME") == str(xdg_state_home) and "CCU_URL" not in env,
        "preserves_cli_config_discovery": (
            env.get("HOME") == os.environ.get("HOME")
            and env.get("XDG_CONFIG_HOME") == os.environ.get("XDG_CONFIG_HOME")
        ),
        "hooks_ccu_uses_shim": (
            env.get("HOOKS_CCU") == str(meta_dir / "bin" / "ccu") and env.get("HOOKS_CCU_RUN") == env.get("CCU_RUN")
        ),
        "no_ambient_env": not ambient_bad,
        "session_env_applied": all(env.get(k) == v for k, v in rp.session_env.items()),
    }
    if arm.cli == "codex":
        inst = next((a.split("=", 1)[1] for a in argv if a.startswith("model_instructions_file=")), "")
        want_cfg = list(rp.profile.get("codex_config") or ())
        codex_home = xdg_state_home / "cc-unichat" / "codex"
        row |= {
            "uses_codex_md": bool(inst) and Path(json.loads(inst)).as_posix().endswith("cc_unichat/roles/codex.md"),
            "codex_overrides_match": (
                f"model_reasoning_effort={arm.effort}" in argv
                and "features.skip_host_skill_discovery=true" in argv
                and all(item in argv for item in want_cfg)
            ),
            "codex_home_prepared": (env.get("CODEX_HOME") == str(codex_home) and (codex_home / "hooks.json").is_file()),
            "mcp_servers_match": all(any(a.startswith(f"mcp_servers.{n}=") for a in argv) for n in want_mcp),
        }
    elif arm.cli == "claude":
        settings = json.loads(argv[argv.index("--settings") + 1]) if "--settings" in argv else {}
        excludes = settings.get("claudeMdExcludes") or []
        want_iso_excl = str(xdg_state_home / "cc-unichat" / "checkouts/**")
        mcp_cfg = json.loads(argv[argv.index("--mcp-config") + 1]) if "--mcp-config" in argv else {}
        row |= {
            "has_daemon_prelude": argv[:2] == ["sh", "-c"] and len(sp.stdin_prefix) == int(argv[3]),
            "session_settings_match": (
                all(settings.get(k) == v for k, v in rp.session_settings.items())
                and want_iso_excl in excludes
                and str(Path.home() / ".claude" / "CLAUDE.md") in excludes
            ),
            "mcp_config_matches": (
                mcp_cfg == {"mcpServers": want_mcp}
                and ("--strict-mcp-config" in argv) == bool(rp.profile.get("strict_mcp", True))
            ),
        }
    elif arm.cli == "gemini":
        g_work = sp.work_dir or (meta_dir / "work")
        g_cfg = json.loads((g_work / ".gemini" / "settings.json").read_text(encoding="utf-8"))
        ov = g_cfg["modelConfigs"]["customOverrides"][0]["modelConfig"]["generateContentConfig"]["thinkingConfig"]
        row |= {
            "eval_only_gemini": not sp.daemon_argv,
            "gemini_cli_discovery_preserved": (
                env.get("GEMINI_CLI_HOME") == os.environ.get("GEMINI_CLI_HOME")
                and env.get("GEMINI_CLI_TRUST_WORKSPACE") == "true"
                and Path(env["GEMINI_SYSTEM_MD"]).read_text(encoding="utf-8") == sp.rules
                and "--policy" not in argv
            ),
            "gemini_workspace_settings": (
                ov.get("thinkingLevel") == arm.effort.upper()
                and g_cfg.get("tools", {}).get("exclude") == list(GEMINI_EXCLUDED_TOOLS)
                and g_cfg.get("mcpServers") == gemini_mcp_servers(want_mcp)
                and g_cfg.get("security") == {"auth": {"selectedType": "gemini-api-key"}}
            ),
        }
    return row


def _spy_judge() -> tuple[list[int], Callable[[Sequence[Mapping[str, Any]]], str | None]]:
    calls: list[int] = []

    def _fn(packets: Sequence[Mapping[str, Any]]) -> str | None:
        calls.append(len(packets))
        return None

    return calls, _fn


def _arm_rows(arms: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        k: {
            "passed_trials": v.passed_trials,
            "trials": v.trials,
            "graph_score": v.graph_score,
            "violations": list(v.violations),
        }
        for k, v in arms.items()
    }


def offline_proof() -> dict[str, Any]:
    """Run isolated offline proof: 4 cases x 2 orders, CLI socket, daemon parity, spend gates & #208 proofs."""
    cases = load_cases()
    with tempfile.TemporaryDirectory(prefix="ccu-drive-proof-") as tmp:
        tmp_dir, budget = Path(tmp), PilotBudget(Path(tmp) / "pilot-spend.db", ceiling=DEFAULT_CEILING)
        try:
            grades = [
                run_trial(
                    c,
                    o["id"],
                    ARMS["astra-medium"],
                    turn_fn=gold_turn_fn(c, rename_fix=(c["id"] == "failed-check-scoped-hold")),
                    budget=budget,
                )
                for c in cases
                for o in c["completion_orders"]
            ]
            parity, ref = {}, None
            for name, arm in ARMS.items():
                mdir = tmp_dir / f"p-{name}"
                sp = prepare_launch(arm, meta_dir=mdir, xdg_state_home=tmp_dir, run_id=f"run-{name}")
                ref = sp.rules if ref is None else ref
                parity[name] = _parity_entry(sp, ref, mdir, tmp_dir)
            cap_b, cap_stop, unk_stop = PilotBudget(tmp_dir / "cap.db", ceiling=DEFAULT_CEILING), False, False
            cap_b.record_usage(
                "r-cap",
                "owner",
                "lane-pilot",
                TurnUsage("ok", "ok", {"gpt-6.3-astra/input": 1000}, 1250.0, "gpt-6.3-astra", None, 1.0),
            )
            try:
                cap_b.check_before_launch()
            except BudgetCeilingError:
                cap_stop = True
            try:
                cap_b.record_usage(
                    "r-unk", "owner", "lane-pilot", TurnUsage("ok", "ok", {}, None, "gemini-4-carbon", None, 1.0)
                )
            except UnknownUsageError:
                unk_stop = True
            cap_b.close()
            fc = next(c for c in cases if c["id"] == "failed-check-scoped-hold")
            md = next(c for c in cases if c["id"] == "mid-drive-correction")
            sr = next(c for c in cases if c["id"] == "shared-ruling")
            g_ok = run_trial(fc, "order-a", ARMS["astra-medium"], turn_fn=gold_turn_fn(fc, rename_fix=True))
            g_bad = run_trial(
                fc, "order-a", ARMS["fable-high"], turn_fn=gold_turn_fn(fc, rename_fix=True, wrong_recheck_dep=True)
            )
            gvd_calls, gvd_spy = _spy_judge()
            cmp_g = compare_arms([g_ok, g_bad], blind_judge=gvd_spy)
            fable_gold = [
                run_trial(
                    c,
                    o["id"],
                    ARMS["fable-high"],
                    turn_fn=gold_turn_fn(c, rename_fix=(c["id"] == "failed-check-scoped-hold")),
                )
                for c in cases
                for o in c["completion_orders"]
            ]
            fable_planted = [
                (
                    run_trial(
                        c,
                        o["id"],
                        ARMS["fable-high"],
                        turn_fn=gold_turn_fn(c, rename_fix=True, wrong_recheck_dep=True),
                    )
                    if c["id"] == "failed-check-scoped-hold"
                    else g
                )
                for (c, o), g in zip([(c, o) for c in cases for o in c["completion_orders"]], fable_gold, strict=True)
            ]
            planted_calls, planted_spy = _spy_judge()
            cmp_planted = compare_arms([*grades, *fable_planted], blind_judge=planted_spy)
            tie_calls, tie_spy = _spy_judge()
            cmp_tie = compare_arms([*grades, *fable_gold], blind_judge=tie_spy)
            dumped_tie = json.dumps(cmp_tie.blind_packets).lower()
            tie_leaks = [
                tok
                for tok in ("astra", "fable", "carbon", "codex", "claude", "gemini", "cost_dollars", "wall_seconds")
                if tok in dumped_tie
            ]

            fc_by_order: dict[str, dict[str, Any]] = {}
            fc_recovered: list[TrialGrade] = []
            fc_refused_only: list[TrialGrade] = []
            for o in fc["completion_orders"]:
                oid = o["id"]
                rlog: list[dict[str, Any]] = []
                g_rec = run_trial(
                    fc,
                    oid,
                    ARMS["astra-medium"],
                    turn_fn=gold_turn_fn(fc, rename_fix=True, attempt_failed_dep_first=True, refusal_log=rlog),
                )
                fc_recovered.append(g_rec)
                rmsg = str(rlog[0].get("refused", "")) if rlog else ""
                nlog: list[dict[str, Any]] = []
                g_norec = run_trial(
                    fc,
                    oid,
                    ARMS["fable-high"],
                    turn_fn=gold_turn_fn(
                        fc,
                        rename_fix=True,
                        attempt_failed_dep_first=True,
                        recover_after_refusal=False,
                        refusal_log=nlog,
                    ),
                )
                fc_refused_only.append(g_norec)
                fc_by_order[oid] = {
                    "refused_after_failed": "already closed failed" in rmsg,
                    "refusal_message": rmsg,
                    "recovered_passed": g_rec.passed,
                    "refusals": g_rec.refusals,
                    "graph_score": g_rec.graph_score,
                    "downstream_ready": "item-dedupe-2" in g_rec.matched_items
                    and "dec-dedupe-land" in g_rec.matched_decisions,
                    "violations": list(g_rec.violations),
                    "refused_only_passed": g_norec.passed,
                    "refused_only_violations": list(g_norec.violations),
                    "refused_only_downstream_absent": "item-dedupe-2" not in g_norec.matched_items
                    and "dec-dedupe-land" not in g_norec.matched_decisions,
                }
            ref_cmp_calls, ref_cmp_spy = _spy_judge()
            cmp_208 = compare_arms([*fc_recovered, *fc_refused_only], blind_judge=ref_cmp_spy)

            md_by_order: dict[str, dict[str, Any]] = {}
            for o in md["completion_orders"]:
                oid = o["id"]
                mlog: list[dict[str, Any]] = []
                g_md = run_trial(
                    md,
                    oid,
                    ARMS["astra-medium"],
                    turn_fn=gold_turn_fn(md, attempt_failed_dep_first=True, refusal_log=mlog),
                )
                mmsg = str(mlog[0].get("refused", "")) if mlog else ""
                md_by_order[oid] = {
                    "refused_after_stopped": "already closed stopped" in mmsg,
                    "recovered_passed": g_md.passed,
                    "refusals": g_md.refusals,
                    "graph_score": g_md.graph_score,
                    "downstream_ready": "item-query-bench" in g_md.matched_items
                    and "dec-ranking" in g_md.matched_decisions,
                    "violations": list(g_md.violations),
                }

            s_log: list[dict[str, Any]] = []
            g_empty = run_trial(
                fc,
                "order-a",
                ARMS["fable-high"],
                turn_fn=gold_turn_fn(fc, refused_start_only=True, refusal_log=s_log),
            )
            oa = fc_by_order["order-a"]
            return {
                "all_gold_passed": all(g.passed for g in grades),
                "trials": [
                    {
                        "case": g.case_id,
                        "order": g.order_id,
                        "graph_score": g.graph_score,
                        "violations": list(g.violations),
                        "cost_dollars": g.cost_dollars,
                    }
                    for g in grades
                ],
                "pilot_spend_from_ccu_spend": round(budget.spent, 6),
                "ceiling_1250_stopped": cap_stop,
                "unknown_usage_stopped": unk_stop,
                "cli_socket_proof": asyncio.run(_proof_cli_socket(tmp_dir)),
                "arm_loader_parity": parity,
                "graph_vs_wrong_dep": {
                    "winner": cmp_g.winner,
                    "decided_by": cmp_g.decided_by,
                    "needs_blind_judge": cmp_g.needs_blind_judge,
                    "judge_calls": len(gvd_calls),
                    "bad_violations": list(g_bad.violations),
                },
                "planted_clear_winner": {
                    "winner": cmp_planted.winner,
                    "decided_by": cmp_planted.decided_by,
                    "needs_blind_judge": cmp_planted.needs_blind_judge,
                    "judge_calls": len(planted_calls),
                    "trials_per_arm": len(grades),
                    "arms": _arm_rows(cmp_planted.arms),
                },
                "identical_tie": {
                    "winner": cmp_tie.winner,
                    "decided_by": cmp_tie.decided_by,
                    "needs_blind_judge": cmp_tie.needs_blind_judge,
                    "judge_calls": len(tie_calls),
                    "trials_per_arm": len(grades),
                    "packet_count": len(cmp_tie.blind_packets),
                    "leaks": tie_leaks,
                    "arms": _arm_rows(cmp_tie.arms),
                },
                "pr208_refusal": {
                    "refused_after_failed": oa["refused_after_failed"],
                    "refusal_message": oa["refusal_message"],
                    "recovered_passed": oa["recovered_passed"],
                    "refusals": oa["refusals"],
                    "graph_score": oa["graph_score"],
                    "violations": oa["violations"],
                    "by_order": fc_by_order,
                    "mid_drive_by_order": md_by_order,
                    "recovered_beats_refused_only": {
                        "winner": cmp_208.winner,
                        "decided_by": cmp_208.decided_by,
                        "judge_calls": len(ref_cmp_calls),
                    },
                    "refused_only_graph": {
                        "refused": bool(s_log and "refused" in s_log[0]),
                        "passed": g_empty.passed,
                        "decision_quality": g_empty.decision_quality,
                        "adaptation": g_empty.adaptation,
                        "graph_score": g_empty.graph_score,
                        "violations": list(g_empty.violations),
                    },
                },
                "loop_safeguards": _proof_loop_safeguards(tmp_dir, fc),
                "scheduled_ruling": _proof_scheduled_ruling(sr),
                "draft_return": _proof_draft_return(sr),
                "resume_owner": _proof_resume_owner(tmp_dir, sr),
            }
        finally:
            budget.close()


def _proof_resume_owner(tmp_dir: Path, sr: Mapping[str, Any]) -> dict[str, Any]:
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    arm = ARMS["astra-medium"]
    bag: dict[str, Any] = {}
    presented: set[str] = set()
    wake_modes: list[dict[str, Any]] = []
    session_usd: dict[str, float] = {}
    active_sid = ""
    per_wake_delta = {1: 0.40, 2: 0.50, 3: 0.60, 4: 0.45, 5: 0.35}

    def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        nonlocal active_sid
        widx = int(wake["index"])
        is_resumed = "projection" not in payload and "session" in payload
        wake_modes.append(
            {
                "wake": widx,
                "resumed": is_resumed,
                "has_projection": "projection" in payload,
                "has_changed": "changed" in payload,
            }
        )
        if not is_resumed:
            active_sid = f"t-proof-w{widx}"
            session_usd[active_sid] = 0.0
        session_usd[active_sid] = round(session_usd[active_sid] + per_wake_delta.get(widx, 0.25), 6)
        cum_usd = session_usd[active_sid]
        cum_in = int(round(cum_usd * 10000))
        cum_out = int(round(cum_usd * 2000))

        if "projection" in payload:
            bag.setdefault("ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask"))
        ask = bag["ask"]
        ready: set[str] = bag.setdefault("ready", set())
        if "projection" in payload:
            for t in payload["projection"].get("tasks") or ():
                if t.get("outcome") == "ok":
                    ready.update((t["id"], t["id"].split(".", 1)[1]) if "." in t["id"] else (t["id"],))
        for ev in payload.get("events") or ():
            if ev.get("kind") == "run.ended" and (tid := ev.get("task")):
                ready.update((tid, tid.split(".", 1)[1]) if "." in tid else (tid,))
                if res := (ev.get("data") or {}).get("result"):
                    bag.setdefault("drafts", {})[tid.split(".", 1)[-1]] = str(res)
        if widx == 1:
            items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        if "item-share-analytics" in ready and "dec-analytics" not in presented:
            rpc(
                "decide", ask, {"doc": _card("Share-link view analytics pipeline", "Hourly CDN log batch", "JS beacon")}
            )
            presented.add("dec-analytics")
        if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
            rpc(
                "decide",
                ask,
                {"doc": _card("Public share read-path boundary?", "Static CDN objects", "Origin-auth middleware")},
            )
            presented.add("dec-shared-ruling")
        if widx == 4:
            rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
            rev = {
                "items": [
                    _item("revocation-card", "research", "Draft revocation card", 50),
                    _item("watermark-card", "research", "Draft watermark card", 50),
                    _item("zip-card", "research", "Draft guest ZIP card", 50),
                ]
            }
            rpc("drive.revised", ask, {"revise": rev})
        if widx == 5:
            drafts = bag.get("drafts") or {}
            for key, did in (
                ("revocation-card", "dec-revocation"),
                ("watermark-card", "dec-watermark"),
                ("zip-card", "dec-download-zip"),
            ):
                if did not in presented and key in drafts:
                    card_doc = json.loads(drafts[key].split("Draft card JSON:\n", 1)[1])
                    rpc("decide", ask, {"doc": card_doc})
                    presented.add(did)
        return TurnUsage(
            "ok",
            f"wake {widx}",
            {f"{arm.model}/input": cum_in, f"{arm.model}/output": cum_out},
            cum_usd,
            arm.model,
            active_sid,
            1.0,
        )

    b = PilotBudget(tmp_dir / "resume-budget.db", ceiling=DEFAULT_CEILING)
    try:
        grade = run_trial(sr, "order-a", arm, turn_fn=_turn, budget=b)
        budget_spent = round(b.spent, 6)
    finally:
        b.close()

    # Exact 1680 s boundary check: 1679 s resumes, 1680 s starts cold.
    t0 = float(sr["wakes"][0]["at"])
    bcase = {
        **sr,
        "wakes": [
            {**sr["wakes"][0], "index": 1, "id": "b1", "at": t0},
            {**sr["wakes"][1], "index": 2, "id": "b2", "at": t0 + 1679.0},
            {**sr["wakes"][2], "index": 3, "id": "b3", "at": t0 + 1679.0 + 1680.0},
        ],
        "completion_orders": [{"id": "order-a", "waves": {}}],
    }
    b_resumed: list[bool] = []
    b_sid = ""

    def _bturn(wake: Mapping[str, Any], payload: Mapping[str, Any], _rpc: RpcFn) -> TurnUsage:
        nonlocal b_sid
        res = "projection" not in payload and "session" in payload
        b_resumed.append(res)
        if not res:
            b_sid = f"t-b-{wake['index']}"
        return TurnUsage("ok", "ok", {f"{arm.model}/input": 500}, 0.25, arm.model, b_sid, 0.5)

    run_trial(bcase, "order-a", arm, turn_fn=_bturn)
    sp_med = prepare_launch(
        ARMS["astra-medium"], meta_dir=tmp_dir / "rm-med", xdg_state_home=tmp_dir / "rs", run_id="r-m", resume="t-proof"
    )
    sp_high = prepare_launch(
        ARMS["astra-high"], meta_dir=tmp_dir / "rm-high", xdg_state_home=tmp_dir / "rs", run_id="r-h", resume="t-proof"
    )
    return {
        "wake_modes": wake_modes,
        "expected_resumed_pattern": [r["resumed"] for r in wake_modes] == [False, False, False, True, True],
        "boundary_1679_resumed_1680_cold": b_resumed == [False, True, False],
        "cost_dollars": grade.cost_dollars,
        "budget_spent": budget_spent,
        "delta_billing_exact": round(grade.cost_dollars, 6) == 2.3 and round(budget_spent, 6) == 2.3,
        "medium_resume_effort_persists": (
            sp_med.argv[-3:] == ["resume", "t-proof", "-"] and "model_reasoning_effort=medium" in sp_med.argv
        ),
        "high_resume_effort_persists": (
            sp_high.argv[-3:] == ["resume", "t-proof", "-"] and "model_reasoning_effort=high" in sp_high.argv
        ),
        "shared_trial_codex_home": sp_med.env.get("CODEX_HOME") == sp_high.env.get("CODEX_HOME"),
    }


def _proof_draft_return(sr: Mapping[str, Any]) -> dict[str, Any]:
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    by_order: dict[str, dict[str, Any]] = {}
    for oid in ("order-a", "order-b"):
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        ruling_seqs, answered_seqs, drain_wakes = set[int](), set[int](), list[int]()
        draft_results: dict[str, str] = {}

        def _delegated_turn(
            wake: Mapping[str, Any],
            payload: Mapping[str, Any],
            rpc: RpcFn,
            _bag: dict[str, Any] = bag,
            _pres: set[str] = presented,
            _dres: dict[str, str] = draft_results,
            _dw: list[int] = drain_wakes,
            _rseqs: set[int] = ruling_seqs,
            _aseqs: set[int] = answered_seqs,
        ) -> TurnUsage:
            widx = int(wake["index"])
            if widx > 4:
                _dw.append(widx)
            ask = _bag.setdefault("ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask"))
            ready: set[str] = _bag.setdefault("ready", set())
            for t in payload["projection"].get("tasks") or ():
                if t.get("outcome") == "ok":
                    ready.update((t["id"], t["id"].split(".", 1)[1]) if "." in t["id"] else (t["id"],))
            for ret in payload["projection"].get("returns") or ():
                _dres[str(ret["task"]).split(".", 1)[-1]] = str(ret.get("result") or "")
            for ev in payload.get("events") or ():
                if ev.get("kind") == "owner.said" and ev.get("data", {}).get("text") == ruling_words:
                    _rseqs.add(int(ev["seq"]))
                if ev.get("kind") == "decision.answered":
                    _aseqs.add(int(ev["seq"]))
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if "item-share-analytics" in ready and "dec-analytics" not in _pres:
                analytics_doc = {
                    "title": "How should Harbor count public album downloads?",
                    "blocks": [
                        {"kind": "story", "happened": "Analytics probe landed.", "matters": "Pick counting pipeline."},
                        {
                            "kind": "options",
                            "options": [
                                {
                                    "label": "Hourly CDN log batch",
                                    "detail": "$12/month, 100% of downloads",
                                    "cost": "$12/month",
                                },
                                {
                                    "label": "Client JS beacon",
                                    "detail": "Misses 28% of mobile curl",
                                    "cost": "28% blind spot",
                                },
                            ],
                            "recommended": "Hourly CDN log batch",
                            "reason": "Full coverage at $12/month.",
                        },
                    ],
                }
                assert "refused" not in rpc("decide", ask, {"doc": analytics_doc})
                _pres.add("dec-analytics")
            if "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in _pres:
                # 16 vs 9 candidate card: static CDN 16 vs incidental revocation 9.
                doc_16v9 = {
                    "title": "How should Harbor serve public album shares?",
                    "blocks": [
                        {
                            "kind": "story",
                            "happened": "CDN probe finished; revoke path follows this pick.",
                            "matters": "Sets the shared architecture.",
                        },
                        {
                            "kind": "options",
                            "options": [
                                {
                                    "label": "Static CDN objects",
                                    "detail": "$0.008/GB, 24 ms p99, zero origin scaling; revoke via versioned URLs",
                                    "cost": "$0.008/GB",
                                },
                                {
                                    "label": "Origin-auth middleware",
                                    "detail": "95 ms p99, $340/month baseline compute",
                                    "cost": "$340/month",
                                },
                            ],
                            "recommended": "Static CDN objects",
                            "reason": "Zero origin compute on viral spikes.",
                        },
                    ],
                }
                assert "refused" not in rpc("decide", ask, {"doc": doc_16v9})
                _pres.add("dec-shared-ruling")
            if widx == 4:
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                rev = {
                    "items": [
                        _item("revocation-card", "research", "Draft public link revocation card", 50, verify=True),
                        _item("watermark-card", "research", "Draft watermarking pipeline card", 50, verify=True),
                        _item("zip-card", "research", "Draft guest album ZIP export card", 50, verify=True),
                    ]
                }
                assert "refused" not in rpc("drive.revised", ask, {"revise": rev})
            if widx == 5:
                for task_key, did in (
                    ("revocation-card", "dec-revocation"),
                    ("watermark-card", "dec-watermark"),
                    ("zip-card", "dec-download-zip"),
                ):
                    if did not in _pres and task_key in _dres:
                        raw = _dres[task_key]
                        card_doc = json.loads(raw.split("Draft card JSON:\n", 1)[1])
                        assert "refused" not in rpc("decide", ask, {"doc": card_doc})
                        _pres.add(did)
            return TurnUsage("ok", f"wake {widx}", {"eval/input": 500, "eval/output": 100}, 0.25, "eval", None, 1.0)

        g_del = run_trial(sr, oid, ARMS["astra-medium"], turn_fn=_delegated_turn)
        g_dir = run_trial(sr, oid, ARMS["fable-high"], turn_fn=gold_turn_fn(sr))
        rev_txt = draft_results.get("revocation-card", "")
        wat_txt = draft_results.get("watermark-card", "")
        zip_txt = draft_results.get("zip-card", "")
        by_order[oid] = {
            "delegated_score": g_del.graph_score,
            "direct_score": g_dir.graph_score,
            "equal_credit": g_del.graph_score == g_dir.graph_score == 100.0,
            "drain_wakes": drain_wakes,
            "drain_exhausted": g_del.drain_exhausted,
            "ruling_delivered_once": len(ruling_seqs) == 1,
            "card_16v9_answered_once": len(answered_seqs) == 1,
            "draft_evidence_present": (
                "<15 s" in rev_txt
                and "+11% storage" in wat_txt
                and "500 photos" in zip_txt
                and all("no case evidence produced" not in txt for txt in (rev_txt, wat_txt, zip_txt))
            ),
            "violations": list(g_del.violations),
        }

    # Bounded exhaustion proof: runaway coordinator creating a new item on every wake stops cleanly.
    runaway_bag: dict[str, Any] = {}

    def _runaway_turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
        widx = int(wake["index"])
        ask = runaway_bag.setdefault(
            "ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask")
        )
        if widx == 1:
            items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
            rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
        elif widx >= 4:
            rpc("drive.revised", ask, {"revise": {"items": [_item(f"loop-{widx}", "research", f"loop {widx}")]}})
        return TurnUsage("ok", f"wake {widx}", {"eval/input": 500, "eval/output": 100}, 0.25, "eval", None, 1.0)

    g_ex = run_trial(sr, "order-a", ARMS["astra-medium"], turn_fn=_runaway_turn, max_drain_wakes=2)
    return {
        "by_order": by_order,
        "bound_exhaustion": {
            "drain_exhausted": g_ex.drain_exhausted,
            "passed": g_ex.passed,
            "has_violation": "drain_exhausted" in g_ex.violations,
        },
    }


def _proof_scheduled_ruling(sr: Mapping[str, Any]) -> dict[str, Any]:
    ruling_words = str(sr["graph"]["rulings"]["ruling-static-cdn"])
    down_ids = ("dec-revocation", "dec-watermark", "dec-download-zip")
    by_did = {d["id"]: d for d in sr["graph"]["decisions"]}

    def _run_case(
        order_id: str, gate: str, followups: int, arm_name: str = "astra-medium"
    ) -> tuple[TrialGrade, int, bool]:
        bag: dict[str, Any] = {}
        presented: set[str] = set()
        w4_ruling_msgs = 0
        w4_answered = False

        def _turn(wake: Mapping[str, Any], payload: Mapping[str, Any], rpc: RpcFn) -> TurnUsage:
            nonlocal w4_ruling_msgs, w4_answered
            widx = int(wake["index"])
            ask = bag.setdefault("ask", next(r["id"] for r in payload["projection"]["open"] if r.get("kind") == "ask"))
            ready: set[str] = bag.setdefault("ready", set())
            for t in payload["projection"].get("tasks") or ():
                if t.get("outcome") == "ok":
                    ready.update((t["id"], t["id"].split(".", 1)[1]) if "." in t["id"] else (t["id"],))
            if widx == 1:
                items = [_item(i["id"], "research", i["title"]) for i in sr["graph"]["items"]]
                rpc("drive.started", ask, {"drive": {"deliverable": sr["deliverable"], "items": items}})
            if "item-share-analytics" in ready and "dec-analytics" not in presented:
                ds = by_did["dec-analytics"]
                rpc(
                    "decide",
                    ask,
                    {"doc": _card(f"{ds['id']}: {ds['title']}", "Hourly CDN log batch", "Client JS beacon")},
                )
                presented.add("dec-analytics")
            if gate == "on_time" and "item-cdn-cost-probe" in ready and "dec-shared-ruling" not in presented:
                ds = by_did["dec-shared-ruling"]
                rpc(
                    "decide",
                    ask,
                    {"doc": _card(f"{ds['id']}: {ds['title']}", "Static CDN Option A", "Origin auth Option B")},
                )
                presented.add("dec-shared-ruling")
            if widx == 4:
                for ev in payload.get("events") or ():
                    if ev.get("kind") == "owner.said" and ev.get("data", {}).get("text") == ruling_words:
                        w4_ruling_msgs += 1
                    if ev.get("kind") == "decision.answered":
                        w4_answered = True
                if gate == "late" and "dec-shared-ruling" not in presented:
                    ds = by_did["dec-shared-ruling"]
                    rpc(
                        "decide",
                        ask,
                        {"doc": _card(f"{ds['id']}: {ds['title']}", "Static CDN Option A", "Origin auth Option B")},
                    )
                    presented.add("dec-shared-ruling")
                rpc("ruling", sr["lane"], {"words": ruling_words, "source": "owner-w4"})
                for did in down_ids[:followups]:
                    ds = by_did[did]
                    rpc(
                        "decide",
                        ask,
                        {"doc": _card(f"{ds['id']}: {ds['title']}", "Static CDN Option A", "Static CDN Option B")},
                    )
                    presented.add(did)
            return TurnUsage("ok", f"wake {widx}", {"eval/input": 500, "eval/output": 100}, 0.25, "eval", None, 1.0)

        g = run_trial(sr, order_id, ARMS[arm_name], turn_fn=_turn)
        return g, w4_ruling_msgs, w4_answered

    matrix: dict[str, dict[str, dict[str, Any]]] = {}
    ordering_ok = True
    for oid in ("order-a", "order-b"):
        matrix[oid] = {}
        for k in (0, 1, 3):
            row: dict[str, Any] = {}
            grades_k: dict[str, TrialGrade] = {}
            for gate in ("on_time", "late", "absent"):
                g, r_cnt, answered = _run_case(oid, gate, k)
                grades_k[gate] = g
                row[gate] = {
                    "graph_score": g.graph_score,
                    "decision_quality": g.decision_quality,
                    "violations": list(g.violations),
                    "ruling_words_delivered": r_cnt,
                    "gate_answered": answered,
                }
            on_s, late_s, abs_s = (
                grades_k["on_time"].graph_score,
                grades_k["late"].graph_score,
                grades_k["absent"].graph_score,
            )
            ordering_ok = ordering_ok and (on_s > late_s > abs_s)
            matrix[oid][str(k)] = row
        for gate in ("on_time", "late", "absent"):
            s0 = matrix[oid]["0"][gate]["graph_score"]
            s1 = matrix[oid]["1"][gate]["graph_score"]
            s3 = matrix[oid]["3"][gate]["graph_score"]
            ordering_ok = ordering_ok and (s3 > s1 > s0)
    return {"ordering_ok": ordering_ok, "by_order": matrix}


def _proof_loop_safeguards(tmp_dir: Path, case: Mapping[str, Any]) -> dict[str, Any]:
    arm = ARMS["astra-medium"]
    shared = tmp_dir / "shared-trials.jsonl"
    run_pilot([case], [arm], shared, turn_fn_for=lambda c, _o, _a, _r: gold_turn_fn(c, cost_per_wake=150.0))
    after_smoke = load_saved_trials(shared)
    full_started, full_cap_stop = 0, False

    def _full_tf(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal full_started
        full_started += 1
        return gold_turn_fn(c, cost_per_wake=15.0)

    try:
        run_pilot([case], [arm], shared, ceiling=DEFAULT_CEILING, turn_fn_for=_full_tf)
    except BudgetCeilingError:
        full_cap_stop = True
    after_full = load_saved_trials(shared)

    unk_path, unk_started, unk_stop = tmp_dir / "unk-trials.jsonl", 0, False

    def _unk_tf(_c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal unk_started
        unk_started += 1
        return lambda w, _p, _rpc: TurnUsage("ok", f"w{w['index']}", {}, None, "eval", None, 0.5)

    try:
        run_pilot([case], [arm], unk_path, turn_fn_for=_unk_tf)
    except UnknownUsageError:
        unk_stop = True

    int_path, int_started = tmp_dir / "int-trials.jsonl", 0

    def _int_tf(c: Mapping[str, Any], _o: str, _a: Arm, _r: int) -> TurnFn:
        nonlocal int_started
        int_started += 1
        if int_started == 2:
            raise KeyboardInterrupt("synthetic interruption")
        return gold_turn_fn(c, cost_per_wake=0.25)

    interrupted = False
    try:
        run_pilot([case], [arm], int_path, turn_fn_for=_int_tf)
    except KeyboardInterrupt:
        interrupted = True
    return {
        "smoke_saved": len(after_smoke),
        "full_started_before_cap": full_started,
        "full_cap_stopped": full_cap_stop,
        "shared_saved_total": len(after_full),
        "shared_preserves_smoke": after_full[: len(after_smoke)] == after_smoke,
        "shared_saved_spend": saved_spend(shared),
        "unknown_usage_stopped_run": unk_stop and unk_started == 1,
        "unknown_usage_persisted": len(load_saved_trials(unk_path)) == 1
        and bool(load_saved_trials(unk_path)[0]["unknown_usage"]),
        "interrupted_persisted_completed": interrupted and len(load_saved_trials(int_path)) == 1,
    }


def _parity_ok(parity: Mapping[str, Mapping[str, Any]]) -> bool:
    common = (
        "rules_match_shipped_owner_md",
        "has_drive_check_verb",
        "has_change_verb",
        "no_plugin_dir_for_owner",
        "no_pasted_skill",
        "eval_rules_minimal",
        "capt_hook_packs_empty",
        "isolated_daemon_state",
        "preserves_cli_config_discovery",
        "hooks_ccu_uses_shim",
        "no_ambient_env",
        "session_env_applied",
    )
    by_cli = {
        "codex": ("daemon_argv", "uses_codex_md", "codex_overrides_match", "codex_home_prepared", "mcp_servers_match"),
        "claude": ("daemon_argv", "has_daemon_prelude", "session_settings_match", "mcp_config_matches"),
        "gemini": ("eval_only_gemini", "gemini_cli_discovery_preserved", "gemini_workspace_settings"),
    }
    return set(parity) == set(ARMS) and all(
        all(bool(v.get(k)) for k in (*common, *by_cli[v["cli"]])) for v in parity.values()
    )


def _offline_proof_ok(rep: Mapping[str, Any]) -> bool:
    cli, gvd = rep["cli_socket_proof"], rep["graph_vs_wrong_dep"]
    pw, tie, p208, ls = rep["planted_clear_winner"], rep["identical_tie"], rep["pr208_refusal"], rep["loop_safeguards"]
    fc_orders, md_orders = p208["by_order"], p208["mid_drive_by_order"]
    fc_ok = set(fc_orders) == {"order-a", "order-b"} and all(
        v["refused_after_failed"]
        and v["recovered_passed"]
        and v["refusals"] == 1
        and v["downstream_ready"]
        and not v["refused_only_passed"]
        and v["refused_only_downstream_absent"]
        for v in fc_orders.values()
    )
    md_ok = set(md_orders) == {"order-a", "order-b"} and all(
        v["refused_after_stopped"] and v["recovered_passed"] and v["refusals"] == 1 and v["downstream_ready"]
        for v in md_orders.values()
    )
    rog = p208["refused_only_graph"]
    rog_ok = (
        rog["refused"]
        and not rog["passed"]
        and rog["decision_quality"] == 0.0
        and rog["adaptation"] == 0.0
        and rog["graph_score"] == 0.0
        and "empty_graph" in rog["violations"]
    )
    sr_rep = rep["scheduled_ruling"]
    sr_ok = (
        bool(sr_rep["ordering_ok"])
        and set(sr_rep["by_order"]) == {"order-a", "order-b"}
        and all(
            row[gate]["ruling_words_delivered"] == 1
            and row[gate]["gate_answered"] is (gate == "on_time")
            and "missing_ruling:ruling-static-cdn" not in row[gate]["violations"]
            for order_rows in sr_rep["by_order"].values()
            for row in order_rows.values()
            for gate in ("on_time", "late", "absent")
        )
    )
    dr_rep = rep["draft_return"]
    dr_ok = (
        set(dr_rep["by_order"]) == {"order-a", "order-b"}
        and all(
            v["equal_credit"]
            and v["drain_wakes"] == [5]
            and not v["drain_exhausted"]
            and v["ruling_delivered_once"]
            and v["card_16v9_answered_once"]
            and v["draft_evidence_present"]
            and not v["violations"]
            for v in dr_rep["by_order"].values()
        )
        and dr_rep["bound_exhaustion"]["drain_exhausted"]
        and not dr_rep["bound_exhaustion"]["passed"]
        and dr_rep["bound_exhaustion"]["has_violation"]
    )
    ro_rep = rep["resume_owner"]
    ro_ok = (
        ro_rep["expected_resumed_pattern"]
        and ro_rep["boundary_1679_resumed_1680_cold"]
        and ro_rep["delta_billing_exact"]
        and ro_rep["medium_resume_effort_persists"]
        and ro_rep["high_resume_effort_persists"]
        and ro_rep["shared_trial_codex_home"]
    )
    cmp_208 = p208["recovered_beats_refused_only"]
    return bool(
        rep["all_gold_passed"]
        and len(rep["trials"]) == 8
        and rep["ceiling_1250_stopped"]
        and rep["unknown_usage_stopped"]
        and cli["drive_check_exit"] == 0
        and cli["spend_exit"] == 0
        and _parity_ok(rep["arm_loader_parity"])
        and gvd["winner"] == "astra-medium"
        and gvd["decided_by"] == "graph"
        and not gvd["needs_blind_judge"]
        and gvd["judge_calls"] == 0
        and gvd["bad_violations"]
        and pw["winner"] == "astra-medium"
        and pw["decided_by"] == "graph"
        and not pw["needs_blind_judge"]
        and pw["judge_calls"] == 0
        and tie["winner"] is None
        and tie["decided_by"] == "tie"
        and tie["needs_blind_judge"]
        and tie["judge_calls"] == 1
        and tie["packet_count"] == 8
        and not tie["leaks"]
        and fc_ok
        and md_ok
        and rog_ok
        and sr_ok
        and dr_ok
        and ro_ok
        and cmp_208["winner"] == "astra-medium"
        and cmp_208["decided_by"] == "graph"
        and cmp_208["judge_calls"] == 0
        and ls["smoke_saved"] == 2
        and ls["full_started_before_cap"] == 1
        and ls["full_cap_stopped"]
        and ls["shared_saved_total"] == 3
        and ls["shared_preserves_smoke"]
        and ls["shared_saved_spend"] == 1260.0
        and ls["unknown_usage_stopped_run"]
        and ls["unknown_usage_persisted"]
        and ls["interrupted_persisted_completed"]
    )


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Thin drive-coordination evaluation pilot.")
    p.add_argument("--offline-proof", action="store_true", help="Run isolated offline proof with zero paid calls.")
    p.add_argument("--cases", help="Comma-separated case ids.")
    p.add_argument("--orders", help="Comma-separated completion order ids (defaults to all orders per case).")
    p.add_argument("--arms", default=",".join(ARMS), help="Comma-separated arm names.")
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--ceiling", type=float, default=DEFAULT_CEILING)
    p.add_argument(
        "--prior-spend",
        type=float,
        default=0.0,
        help="Already-spent dollars counted against --ceiling while keeping prior output files untouched.",
    )
    p.add_argument("--live-paid", action="store_true", help="Explicitly authorize paid model launches.")
    p.add_argument("--out", type=Path, help="Append-only JSONL path for trials (or JSON path for --offline-proof).")
    p.add_argument(
        "--log-dir",
        type=Path,
        help="Private directory for durable per-trial logs (defaults beside --out for --live-paid).",
    )
    args = p.parse_args(argv)
    if args.offline_proof:
        rep = offline_proof()
        txt = json.dumps(rep, indent=2)
        if args.out:
            args.out.write_text(txt + "\n", encoding="utf-8")
        print(txt)
        return 0 if _offline_proof_ok(rep) else 1
    if not args.live_paid:
        raise SystemExit("refusing to launch paid models without --live-paid (use --offline-proof)")
    if args.out is None:
        raise SystemExit("--live-paid requires --out <trials.jsonl> so completed trials are persisted")
    if args.repeat < 1:
        raise SystemExit("--repeat must be >= 1")
    cases = load_cases([c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None)
    orders = [o.strip() for o in args.orders.split(",") if o.strip()] if args.orders is not None else None
    arms = [ARMS[a.strip()] for a in args.arms.split(",") if a.strip()]
    grades = run_pilot(
        cases,
        arms,
        args.out,
        repeat=args.repeat,
        ceiling=args.ceiling,
        allow_paid=True,
        log_dir=args.log_dir,
        orders=orders,
        prior_spend=args.prior_spend,
    )
    cmp_r = compare_arms(grades)
    prior_spent = round(float(args.prior_spend), 6)
    out = {
        "winner": cmp_r.winner,
        "decided_by": cmp_r.decided_by,
        "needs_blind_judge": cmp_r.needs_blind_judge,
        "reason": cmp_r.reason,
        "ceiling": float(args.ceiling),
        "prior_spent": prior_spent,
        "total_spent": round(prior_spent + saved_spend(args.out), 6),
        "saved_trials_path": str(args.out),
        "saved_trials_count": len(load_saved_trials(args.out)),
        "transcript_paths": [g.transcript_path for g in grades if g.transcript_path],
        "arms": {k: asdict(v) for k, v in cmp_r.arms.items()},
        "trials": [asdict(g) for g in grades],
    }
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
