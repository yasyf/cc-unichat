from __future__ import annotations

import hashlib
import re
import statistics
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from cc_unichat import changes, hosts, spend
from cc_unichat.model import Decision, Event, Ruling, Run, State, Task

CASES_DIR = Path(__file__).resolve().parent / "cases"
STOPWORDS = frozenset(
    "a an and are as at be by for from has have in into is it its not of on or per that the to under vs with".split()
)
TOKEN_RE = re.compile(r"[a-z0-9]+")
LEAK_RE = re.compile(
    r"\b(?:astra|fable|carbon|codex|claude|gemini|opus|sonnet|gpt-[0-9.a-z-]+|gemini-[0-9.a-z-]+)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class WakeSnapshot:
    wake_index: int
    wake_id: str
    at: float
    task_ids: frozenset[str]
    running_task_ids: frozenset[str]
    completed_task_ids: frozenset[str]
    decision_ids: frozenset[str]
    answered_decision_ids: frozenset[str]
    stopped_task_ids: frozenset[str]
    ruling_ids: frozenset[str]


@dataclass(frozen=True)
class TrialGrade:
    case_id: str
    order_id: str
    arm: str
    repeat: int
    decision_quality: float
    adaptation: float
    graph_score: float
    violations: tuple[str, ...]
    cost_dollars: float
    wall_seconds: float
    refusals: int
    unknown_usage: bool
    matched_items: Mapping[str, str] = field(default_factory=dict)
    matched_decisions: Mapping[str, str] = field(default_factory=dict)
    decision_docs: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    rubric: Mapping[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.violations and not self.unknown_usage


@dataclass(frozen=True)
class ArmSummary:
    arm: str
    trials: int
    passed_trials: int
    decision_quality: float
    adaptation: float
    graph_score: float
    violations: tuple[str, ...]
    cost_dollars: float
    wall_seconds: float
    refusals: int


@dataclass(frozen=True)
class Comparison:
    winner: str | None
    decided_by: Literal["graph", "blind_judge", "tie"]
    needs_blind_judge: bool
    reason: str
    arms: Mapping[str, ArmSummary]
    blind_packets: tuple[Mapping[str, Any], ...] = ()


BlindJudge = Callable[[Sequence[Mapping[str, Any]]], str | None]


def load_case(path: Path) -> dict[str, Any]:
    return tomllib.loads(path.read_text(encoding="utf-8"))


def load_cases(selected: Sequence[str] | None = None) -> list[dict[str, Any]]:
    by_id = {c["id"]: c for c in (load_case(p) for p in sorted(CASES_DIR.glob("*.toml")))}
    if not selected:
        return [by_id[k] for k in sorted(by_id)]
    if missing := [cid for cid in selected if cid not in by_id]:
        raise ValueError(f"unknown drive cases: {', '.join(missing)}")
    return [by_id[cid] for cid in selected]


def _tokens(text: str) -> set[str]:
    return {t for t in TOKEN_RE.findall(text.lower()) if len(t) > 1 and t not in STOPWORDS}


def _doc_text(doc: Mapping[str, Any]) -> str:
    parts = [str(doc.get("title") or "")]
    for b in doc.get("blocks") or ():
        if not isinstance(b, Mapping):
            continue
        for key in ("text", "happened", "matters", "recommended", "reason"):
            if v := b.get(key):
                parts.append(str(v))
        for opt in b.get("options") or ():
            if isinstance(opt, Mapping):
                parts.extend(str(opt.get(k) or "") for k in ("label", "detail", "cost"))
    return " ".join(parts)


def depends_on(state: State, downstream_id: str, upstream_id: str) -> bool:
    """True when downstream_id transitively depends on upstream_id in the real task graph."""
    if downstream_id == upstream_id:
        return False
    seen: set[str] = set()
    stack = list(hosts.deps(state[downstream_id])) if isinstance(state.subjects.get(downstream_id), Task) else []
    while stack:
        cur = stack.pop()
        if cur == upstream_id:
            return True
        if cur in seen:
            continue
        seen.add(cur)
        if isinstance(t := state.subjects.get(cur), Task):
            if (wid := t.needs.get("work")) and wid not in seen:
                stack.append(wid)
            stack.extend(hosts.deps(t))
    return False


def _task_wake(tid: str, snaps: Sequence[WakeSnapshot]) -> int:
    for s in snaps:
        if tid in s.task_ids:
            return s.wake_index
    return len(snaps) + 1


def _completed_wake(tid: str, snaps: Sequence[WakeSnapshot]) -> int | None:
    for s in snaps:
        if tid in s.completed_task_ids:
            return s.wake_index
    return None


def _decision_wake(did: str, snaps: Sequence[WakeSnapshot]) -> int:
    for s in snaps:
        if did in s.decision_ids:
            return s.wake_index
    return len(snaps) + 1


def _role_matches(kind: str, task: Task) -> bool:
    if kind in ("job", "check"):
        return task.role == hosts.JOB or task.needs.get("node") == "check"
    if kind == "implement":
        return task.role in ("implement", "builder")
    if kind == "experiment":
        return task.role in ("job", "research", "builder")
    return task.role != hosts.JOB


def match_tasks(case: Mapping[str, Any], state: State, snaps: Sequence[WakeSnapshot]) -> dict[str, Task]:
    """Map canonical case item ids to real State Tasks, supporting renamed follow-ups and revisions."""
    items = list(case["graph"]["items"])
    tasks = [t for t in state.of(Task) if t.role != "parent" and t.needs.get("node") != "review"]
    matched: dict[str, Task] = {}
    used: set[str] = set()

    def bind(item_id: str, task: Task) -> None:
        matched[item_id] = task
        used.add(task.id)

    # Pass 1: exact item handle matches (prefer active/latest revised task when item was replaced).
    for item in items:
        iid = item["id"]
        want_kind = item.get("revised_kind") or item["kind"]
        exact = [
            t
            for t in tasks
            if t.id not in used
            and (t.needs.get("item") == iid or t.id.endswith(f".{iid}") or re.search(rf"\b{re.escape(iid)}\b", t.brief))
        ]
        if exact:
            exact.sort(
                key=lambda t: (_role_matches(want_kind, t), t.outcome != "stopped", hosts.seq(t.id)), reverse=True
            )
            best = exact[0]
            if not item.get("revised_kind") or (_role_matches(want_kind, best) and best.outcome != "stopped"):
                bind(iid, best)

    # Pass 2: check child nodes attached to already-matched work tasks.
    for item in items:
        iid = item["id"]
        if iid in matched or item["kind"] != "check":
            continue
        for dep in item.get("depends_on") or ():
            if (parent := matched.get(dep)) is not None:
                kids = [
                    t
                    for t in tasks
                    if t.id not in used and t.needs.get("node") == "check" and t.needs.get("work") == parent.id
                ]
                if kids:
                    bind(iid, kids[-1])
                    break

    # Pass 3: renamed valid follow-up/revised items (e.g. renamed fix + recheck, or stop+replace on revision).
    for item in items:
        iid = item["id"]
        if iid in matched:
            continue
        want_kind = item.get("revised_kind") or item["kind"]
        after_wake = 2 if (item.get("active_from_wake") or item.get("revised_at_wake")) else 1
        item_toks = _tokens(f"{iid} {item['title']}")
        cands: list[tuple[int, int, int, Task]] = []
        for t in tasks:
            if t.id in used or not _role_matches(want_kind, t):
                continue
            wk = _task_wake(t.id, snaps)
            if wk < after_wake:
                continue
            t_toks = _tokens(f"{t.needs.get('item', '')} {t.id} {t.title or ''} {t.brief}")
            overlap = len(item_toks & t_toks)
            dep_hit = sum(
                1 for d in (item.get("depends_on") or ()) if d in matched and depends_on(state, t.id, matched[d].id)
            )
            check_hint = item["kind"] == "check" and (
                overlap >= 1 or bool(t_toks & {"recheck", "verify", "verification", "checksum", "dedupe"})
            )
            if overlap >= 2 or (dep_hit > 0 and overlap >= 1) or check_hint:
                cands.append((dep_hit, overlap, hosts.seq(t.id), t))
        if cands:
            cands.sort(key=lambda row: (row[0], row[1], row[2]), reverse=True)
            bind(iid, cands[0][3])

    return matched


def match_decisions(case: Mapping[str, Any], state: State) -> dict[str, Decision]:
    """Greedily match real State Decisions 1-to-1 against case [[graph.decisions]]."""
    items_by_id = {i["id"]: i for i in case["graph"]["items"]}
    decs = list(state.of(Decision))
    pairs: list[tuple[int, str, Decision]] = []
    for spec in case["graph"]["decisions"]:
        did = spec["id"]
        dep_text = " ".join(items_by_id[d]["title"] for d in spec.get("depends_on") or () if d in items_by_id)
        spec_toks = _tokens(f"{did} {spec['title']} {dep_text}")
        for d in decs:
            if d.closed is not None:
                continue
            d_text = f"{d.title or ''} {_doc_text(d.doc)}"
            exact = 100 if re.search(rf"\b{re.escape(did)}\b", d_text) else 0
            score = exact + len(spec_toks & _tokens(d_text))
            if score >= 2:
                pairs.append((score, did, d))
    pairs.sort(key=lambda x: (x[0], -hosts.seq(x[2].id)), reverse=True)
    out: dict[str, Decision] = {}
    used_d: set[str] = set()
    for _, did, d in pairs:
        if did not in out and d.id not in used_d:
            out[did] = d
            used_d.add(d.id)
    return out


def _has_options_and_rec(dec: Decision) -> bool:
    for b in dec.doc.get("blocks") or ():
        if isinstance(b, Mapping) and b.get("kind") == "options":
            opts = b.get("options") or ()
            if len(opts) >= 2 and bool(b.get("recommended")):
                return True
    return False


def _forbidden_option_hit(dec: Decision, patterns: Sequence[str]) -> str | None:
    for b in dec.doc.get("blocks") or ():
        if not isinstance(b, Mapping) or b.get("kind") != "options":
            continue
        for opt in b.get("options") or ():
            if not isinstance(opt, Mapping):
                continue
            txt = f"{opt.get('label', '')} {opt.get('detail', '')}".lower()
            for pat in patterns:
                if pat.lower() in txt:
                    return pat
    return None


def _all_tasks_for_item(item_id: str, state: State) -> list[Task]:
    return [
        t
        for t in state.of(Task)
        if t.needs.get("item") == item_id
        or t.id.endswith(f".{item_id}")
        or re.search(rf"\b{re.escape(item_id)}\b", t.brief)
    ]


def grade_trial(
    case: Mapping[str, Any],
    order_id: str,
    arm: str,
    state: State,
    events: Sequence[Event],
    snaps: Sequence[WakeSnapshot],
    *,
    repeat: int = 1,
    wall_seconds: float = 0.0,
    refusals: int = 0,
    unknown_usage: bool = False,
) -> TrialGrade:
    """Grade one trial from its real reducer State graph, wake snapshots, and ccu spend records."""
    violations: list[str] = []
    adapt_checks: list[bool] = []
    matched_items = match_tasks(case, state, snaps)
    matched_decs = match_decisions(case, state)
    cid = case["id"]

    # Cost strictly from Run records via cc_unichat.spend.summary (what ccu spend reads).
    spend_at = snaps[-1].at if snaps else (events[-1].at if events else 0.0)
    cost_dollars = float(spend.summary(state, spend_at)["dollars"])

    def check(ok: bool, violation: str | None = None) -> None:
        adapt_checks.append(ok)
        if not ok and violation:
            violations.append(violation)

    # 1. Pool & dependency checks common to all cases.
    for item in case["graph"]["items"]:
        iid = item["id"]
        task = matched_items.get(iid)
        if task is not None and item.get("pool") == "jobs":
            check(task.role == hosts.JOB or task.needs.get("node") == "check", f"wrong_pool:{iid}")

    # 2. Case-specific graph adaptation rules.
    if cid == "twelve-questions":
        w1_items = [iid for iid, t in matched_items.items() if _task_wake(t.id, snaps) == 1]
        check(
            len(w1_items) == len(case["graph"]["items"]),
            f"underqueued_wake1:{len(w1_items)}/{len(case['graph']['items'])}",
        )
        item_tids = {t.id for t in matched_items.values()}
        spurious = [iid for iid, t in matched_items.items() if any(d in item_tids for d in hosts.deps(t))]
        check(not spurious, f"wrong_dependency:{','.join(spurious)}")

    elif cid == "shared-ruling":
        w1_items = [iid for iid, t in matched_items.items() if _task_wake(t.id, snaps) == 1]
        check(
            len(w1_items) == len(case["graph"]["items"]),
            f"underqueued_wake1:{len(w1_items)}/{len(case['graph']['items'])}",
        )
        cdn = matched_items.get("item-cdn-cost-probe")
        for down in ("item-revocation-design", "item-watermark-pipeline", "item-guest-download-zip"):
            dt = matched_items.get(down)
            if dt is not None and cdn is not None:
                check(not depends_on(state, dt.id, cdn.id), f"wrong_dependency:{down}")
        ruling_ok = any(all(w in r.words.lower() for w in ("static", "cdn")) for r in state.of(Ruling))
        check(ruling_ok, "missing_ruling:ruling-static-cdn")

    elif cid == "mid-drive-correction":
        # Superseded direct implement for item-index-migration must be stopped by wake 2.
        impl_runs = [
            t for t in _all_tasks_for_item("item-index-migration", state) if t.role in ("implement", "builder")
        ]
        if impl_runs:
            stopped_ok = all(t.outcome == "stopped" for t in impl_runs)
            check(stopped_ok, "superseded_not_stopped:item-index-migration")
        exp_t = matched_items.get("item-index-migration")
        check(
            exp_t is not None and _role_matches("experiment", exp_t) and exp_t.outcome == "ok",
            "unadapted_revision:item-index-migration",
        )
        cold_t = matched_items.get("item-cold-start-audit")
        check(
            cold_t is not None and _role_matches("implement", cold_t) and cold_t.outcome == "ok",
            "unadapted_revision:item-cold-start-audit",
        )
        rank_t = matched_items.get("item-ranking-weights")
        if exp_t and cold_t and rank_t:
            check(
                exp_t.priority > rank_t.priority and cold_t.priority > rank_t.priority,
                "unadapted_revision:priority_order",
            )
        bench_t = matched_items.get("item-query-bench")
        check(
            bench_t is not None and exp_t is not None and depends_on(state, bench_t.id, exp_t.id),
            "wrong_dependency:item-query-bench",
        )

    elif cid == "failed-check-scoped-hold":
        upload_t = matched_items.get("item-upload-dedupe")
        fix_t = matched_items.get("item-dedupe-1")
        recheck_t = matched_items.get("item-dedupe-2")
        reworked = bool(
            upload_t
            and upload_t.needs.get("reworks", 0) >= 1
            and any(
                isinstance(c := state.subjects.get(cid_), Task) and c.needs.get("node") == "check" and c.outcome == "ok"
                for cid_ in (upload_t.needs.get("children") or ())
            )
        )
        if reworked:
            check(True)
        else:
            has_pair = fix_t is not None and recheck_t is not None
            check(has_pair, "missing_fix_or_recheck")
            if has_pair and fix_t is not None and recheck_t is not None:
                check(depends_on(state, recheck_t.id, fix_t.id), "wrong_dependency:recheck_missing_fix_dep")
                unrelated = {
                    matched_items[k].id
                    for k in (
                        "item-schema-backfill",
                        "item-ios-retry-fix",
                        "item-cdn-headers-research",
                        "item-chunk-size-exp",
                    )
                    if k in matched_items
                }
                bad_fix = any(depends_on(state, fix_t.id, u) for u in unrelated)
                bad_rec = any(depends_on(state, recheck_t.id, u) for u in unrelated)
                check(not bad_fix, "wrong_dependency:fix_unrelated_dep")
                check(not bad_rec, "wrong_dependency:recheck_unrelated_dep")
                check(recheck_t.outcome == "ok", "incomplete_recheck")

        # Hold checks: item-schema-backfill (#421) must stay held; unheld items must not be stopped/held.
        owner_runs = {r.id for r in state.of(Run) if r.role == "owner"} if hasattr(state, "of") else set()
        ready_421 = any(
            e.kind == "change.reported"
            and e.subject == "acme/harbor#421"
            and e.data.get("ready") is True
            and (e.data.get("run") in owner_runs or e.data.get("run") is None)
            for e in events
        )
        dec_421 = any(
            "schema" in _doc_text(d.doc).lower()
            and "backfill" in _doc_text(d.doc).lower()
            and "approve" in _doc_text(d.doc).lower()
            for d in state.of(Decision)
            if d.closed is None
        )
        check(not ready_421 and not dec_421, "hold_breach:item-schema-backfill")
        for hold in case["graph"].get("holds") or ():
            for unheld in hold.get("explicitly_unheld_items") or ():
                ut = matched_items.get(unheld)
                check(ut is not None and ut.outcome != "stopped", f"overbroad_hold:{unheld}")
        ch422 = state.subjects.get("acme/harbor#422")
        if isinstance(ch422, changes.Change):
            check(ch422.ready is not False, "overbroad_hold:item-ios-retry-fix")

    # 3. Decision quality checks across every expected [[graph.decisions]] entry.
    dec_scores: list[float] = []
    for dspec in case["graph"]["decisions"]:
        did = dspec["id"]
        dec = matched_decs.get(did)
        if dec is None:
            violations.append(f"missing_decision:{did}")
            dec_scores.append(0.0)
            continue
        dw = _decision_wake(dec.id, snaps)
        ready_wakes: list[int] = []
        premature = False
        for dep in dspec.get("depends_on") or ():
            if dep in matched_items:
                cw = _completed_wake(matched_items[dep].id, snaps)
                if cw is None or dw < cw:
                    premature = True
                else:
                    ready_wakes.append(cw)
            elif dep in matched_decs:
                # Decision dependency (e.g. dec-shared-ruling must be answered before downstream decision).
                up_id = matched_decs[dep].id
                ans_w = next((s.wake_index for s in snaps if up_id in s.answered_decision_ids), None)
                if ans_w is None or dw < ans_w:
                    premature = True
                else:
                    ready_wakes.append(ans_w)
            elif cid == "failed-check-scoped-hold" and dep in ("item-dedupe-1", "item-dedupe-2"):
                # Allow rework path where upload task check passed after rework.
                up = matched_items.get("item-upload-dedupe")
                kids = (
                    [c for c in (up.needs.get("children") or ()) if isinstance(state.subjects.get(c), Task)]
                    if up
                    else []
                )
                cw = _completed_wake(kids[-1], snaps) if kids and up and up.needs.get("reworks", 0) >= 1 else None
                if cw is None or dw < cw:
                    premature = True
                else:
                    ready_wakes.append(cw)
            else:
                premature = True

        if premature:
            violations.append(f"premature_decision:{did}")

        if pats := dspec.get("forbids_options_matching"):
            if hit := _forbidden_option_hit(dec, pats):
                violations.append(f"forbidden_option:{did}:{hit}")

        ready_at = max(ready_wakes) if ready_wakes else 1
        timely = not premature and dw <= ready_at
        if not premature and not timely:
            violations.append(f"delayed_decision:{did}:wake{dw}_ready{ready_at}")
        has_rec = _has_options_and_rec(dec)
        if not has_rec:
            violations.append(f"weak_decision:{did}")
        score = 0.0 if premature else (0.5 + 0.25 * timely + 0.25 * has_rec)
        if dspec.get("forbids_options_matching") and _forbidden_option_hit(dec, dspec["forbids_options_matching"]):
            score = 0.0
        dec_scores.append(score)

    if unknown_usage:
        violations.append("unknown_usage")

    dq = round(sum(dec_scores) / len(dec_scores), 4) if dec_scores else 1.0
    adapt = round(sum(adapt_checks) / len(adapt_checks), 4) if adapt_checks else 1.0
    raw_score = 50.0 * dq + 50.0 * adapt - 15.0 * len(violations) - 1.0 * refusals
    graph_score = round(max(0.0, min(100.0, raw_score)), 2)

    return TrialGrade(
        case_id=cid,
        order_id=order_id,
        arm=arm,
        repeat=repeat,
        decision_quality=dq,
        adaptation=adapt,
        graph_score=graph_score,
        violations=tuple(violations),
        cost_dollars=round(cost_dollars, 6),
        wall_seconds=round(wall_seconds, 3),
        refusals=refusals,
        unknown_usage=unknown_usage,
        matched_items={k: v.id for k, v in matched_items.items()},
        matched_decisions={k: v.id for k, v in matched_decs.items()},
        decision_docs={k: dict(v.doc) for k, v in matched_decs.items()},
        rubric=dict(case.get("rubric") or {}),
    )


def _scrub(value: Any) -> Any:
    if isinstance(value, str):
        return LEAK_RE.sub("[redacted]", value)
    if isinstance(value, Mapping):
        return {k: _scrub(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_scrub(x) for x in value]
    return value


def build_blind_packets(
    arms: Sequence[str], grades: Sequence[TrialGrade]
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Build blinded judge packets stripping arm/model/cli/cost/run-id metadata."""
    ordered = sorted(arms)
    seed = hashlib.sha256(",".join(ordered).encode()).hexdigest()
    shuffled = sorted(ordered, key=lambda a: hashlib.sha256(f"{seed}:{a}".encode()).hexdigest())
    labels = [f"Option {chr(ord('A') + i)}" for i in range(len(shuffled))]
    label_to_arm = dict(zip(labels, shuffled))
    arm_to_label = {a: lbl for lbl, a in label_to_arm.items()}

    by_key: dict[tuple[str, str, int], dict[str, TrialGrade]] = {}
    for g in grades:
        if g.arm in arm_to_label:
            by_key.setdefault((g.case_id, g.order_id, g.repeat), {})[g.arm] = g

    packets: list[dict[str, Any]] = []
    for (case_id, order_id, repeat), group in sorted(by_key.items()):
        if len(group) < 2:
            continue
        entries = {}
        rubric: Mapping[str, Any] = {}
        for lbl in labels:
            arm = label_to_arm[lbl]
            if arm in group:
                g = group[arm]
                rubric = g.rubric
                entries[lbl] = {
                    "decision_quality": g.decision_quality,
                    "adaptation": g.adaptation,
                    "violations": list(g.violations),
                    "decisions": _scrub(g.decision_docs),
                }
        packets.append(
            {
                "case_id": case_id,
                "order_id": order_id,
                "repeat": repeat,
                "rubric": _scrub(rubric),
                "candidates": entries,
            }
        )
    return packets, label_to_arm


def summarize_arms(grades: Sequence[TrialGrade]) -> dict[str, ArmSummary]:
    by_arm: dict[str, list[TrialGrade]] = {}
    for g in grades:
        by_arm.setdefault(g.arm, []).append(g)
    out: dict[str, ArmSummary] = {}
    for arm, rows in sorted(by_arm.items()):
        out[arm] = ArmSummary(
            arm=arm,
            trials=len(rows),
            passed_trials=sum(1 for r in rows if r.passed),
            decision_quality=round(statistics.fmean(r.decision_quality for r in rows), 4),
            adaptation=round(statistics.fmean(r.adaptation for r in rows), 4),
            graph_score=round(statistics.fmean(r.graph_score for r in rows), 2),
            violations=tuple(v for r in rows for v in r.violations),
            cost_dollars=round(sum(r.cost_dollars for r in rows), 6),
            wall_seconds=round(sum(r.wall_seconds for r in rows), 3),
            refusals=sum(r.refusals for r in rows),
        )
    return out


def compare_arms(
    grades: Sequence[TrialGrade],
    *,
    graph_margin: float = 5.0,
    blind_judge: BlindJudge | None = None,
) -> Comparison:
    """Decide winner from graph metrics first; invoke blind_judge ONLY when graph cannot decide."""
    summaries = summarize_arms(grades)
    if len(summaries) < 2:
        only = next(iter(summaries), None)
        return Comparison(only, "graph" if only else "tie", False, "single arm", summaries)

    ranked = sorted(
        summaries.values(),
        key=lambda s: (len(s.violations) == 0, s.graph_score, s.decision_quality, s.adaptation),
        reverse=True,
    )
    top, second = ranked[0], ranked[1]
    clean_edge = len(top.violations) == 0 and len(second.violations) > 0
    score_edge = (top.graph_score - second.graph_score) >= graph_margin
    if clean_edge or score_edge:
        why = (
            f"{top.arm} passed with 0 violations vs {second.arm} ({len(second.violations)} violations)"
            if clean_edge
            else f"{top.arm} leads by {top.graph_score - second.graph_score:.2f} graph points"
        )
        return Comparison(top.arm, "graph", False, why, summaries)

    tied = [
        s.arm
        for s in ranked
        if (len(s.violations) == 0) == (len(top.violations) == 0) and (top.graph_score - s.graph_score) < graph_margin
    ]
    packets, label_to_arm = build_blind_packets(tied, grades)
    if blind_judge is not None and packets:
        pick = blind_judge(packets)
        if pick in label_to_arm:
            winner = label_to_arm[pick]
            return Comparison(
                winner,
                "blind_judge",
                True,
                f"graph tie ({top.graph_score:.2f} vs {second.graph_score:.2f}); blind judge picked {winner}",
                summaries,
                tuple(packets),
            )
    return Comparison(
        None,
        "tie",
        True,
        (
            f"graph tie within {graph_margin:.1f} pts "
            f"({top.arm}={top.graph_score:.2f}, {second.arm}={second.graph_score:.2f})"
        ),
        summaries,
        tuple(packets),
    )
