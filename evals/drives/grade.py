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
STOP = frozenset(
    "a an and are as at be by for from has have in into is it its not of on or per that the to under vs with".split()
)
CHECK_STOP = frozenset("check item re run".split())
TOKEN_RE = re.compile(r"[a-z0-9]+")
LEAK_RE = re.compile(
    r"\b(?:astra|fable|carbon|codex|claude|gemini|opus|sonnet|gpt-[0-9.a-z-]+|gemini-[0-9.a-z-]+)\b", re.I
)
HOLD_OTHER = ("item-schema-backfill", "item-ios-retry-fix", "item-cdn-headers-research", "item-chunk-size-exp")


@dataclass(frozen=True)
class WakeSnapshot:
    wake_index: int
    wake_id: str
    at: float
    task_ids: frozenset[str]
    completed_task_ids: frozenset[str]
    decision_ids: frozenset[str]
    answered_decision_ids: frozenset[str]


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
    transcript_path: str | None = None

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


def load_cases(selected: Sequence[str] | None = None) -> list[dict[str, Any]]:
    by_id = {c["id"]: c for c in (tomllib.loads(p.read_text("utf-8")) for p in sorted(CASES_DIR.glob("*.toml")))}
    if not selected:
        return [by_id[k] for k in sorted(by_id)]
    if missing := [cid for cid in selected if cid not in by_id]:
        raise ValueError(f"unknown drive cases: {', '.join(missing)}")
    return [by_id[cid] for cid in selected]


def _tokens(text: str) -> set[str]:
    return {t for t in TOKEN_RE.findall(text.lower()) if len(t) > 1 and t not in STOP}


def _doc_text(doc: Mapping[str, Any]) -> str:
    parts = [str(doc.get("title") or "")]
    for b in (b for b in doc.get("blocks") or () if isinstance(b, Mapping)):
        parts.extend(str(b[k]) for k in ("text", "happened", "matters", "recommended", "reason") if b.get(k))
        for opt in (o for o in b.get("options") or () if isinstance(o, Mapping)):
            parts.extend(str(opt.get(k) or "") for k in ("label", "detail", "cost"))
    return " ".join(parts)


def depends_on(state: State, downstream_id: str, upstream_id: str) -> bool:
    """True when downstream_id transitively depends on upstream_id in the real task graph."""
    if downstream_id == upstream_id or not isinstance(src := state.subjects.get(downstream_id), Task):
        return False
    seen, stack = set[str](), list(hosts.deps(src))
    while stack:
        cur = stack.pop()
        if cur == upstream_id:
            return True
        if cur not in seen:
            seen.add(cur)
            if isinstance(t := state.subjects.get(cur), Task):
                if (wid := t.needs.get("work")) and wid not in seen:
                    stack.append(wid)
                stack.extend(hosts.deps(t))
    return False


def _wake_of(tid: str, snaps: Sequence[WakeSnapshot], attr: str) -> int | None:
    return next((s.wake_index for s in snaps if tid in getattr(s, attr)), None)


def _role_ok(kind: str, task: Task) -> bool:
    if kind in ("job", "check"):
        return task.role == hosts.JOB or task.needs.get("node") == "check"
    if kind == "implement":
        return task.role in ("implement", "builder")
    return task.role in ("job", "research", "builder") if kind == "experiment" else task.role != hosts.JOB


def _handle_hit(iid: str, t: Task) -> bool:
    if t.needs.get("node") == "check":
        cid, cmd = str(t.needs.get("check_id") or ""), str(t.needs.get("command") or "")
        return cid == iid or bool(re.search(rf"\b{re.escape(iid)}\b", f"{cid} {cmd}"))
    return t.needs.get("item") == iid or t.id.endswith(f".{iid}") or bool(re.search(rf"\b{re.escape(iid)}\b", t.brief))


def _unique_best(scored: Sequence[tuple[tuple[int, ...], Task]]) -> Task | None:
    if not scored:
        return None
    top = max(sc for sc, _ in scored)
    winners = [t for sc, t in scored if sc == top]
    return winners[0] if len(winners) == 1 else None


def _check_score(item: Mapping[str, Any], t: Task, *, is_child: bool, dep_hits: int = 0) -> tuple[int, ...] | None:
    iid = str(item["id"])
    itoks = _tokens(f"{iid} {item['title']}") - CHECK_STOP
    dep_toks = set().union(*(_tokens(str(d)) for d in item.get("depends_on") or ())) - CHECK_STOP
    spec_toks = itoks - dep_toks or itoks
    if is_child:
        cid, cmd = str(t.needs.get("check_id") or ""), str(t.needs.get("command") or "")
        cid_toks = _tokens(f"{cid} {t.title or ''}") - CHECK_STOP
        cmd_toks = _tokens(cmd) - CHECK_STOP
        exact_id = int(cid == iid)
        exact_cmd = int(bool(re.search(rf"\b{re.escape(iid)}\b", f"{cid} {cmd}")))
        spec_cid, all_cid = len(spec_toks & cid_toks), len(itoks & cid_toks)
        spec_cmd, all_cmd = len(spec_toks & cmd_toks), len(itoks & cmd_toks)
        if not (exact_id or exact_cmd or spec_cid or spec_cmd):
            return None
        return (exact_id, exact_cmd, spec_cid, all_cid, spec_cmd, all_cmd)
    id_toks = _tokens(f"{t.needs.get('item', '')} {t.title or ''}") - CHECK_STOP
    all_toks = id_toks | (_tokens(f"{t.brief} {t.needs.get('command', '')}") - CHECK_STOP)
    spec_id, spec_all, all_ov = len(spec_toks & id_toks), len(spec_toks & all_toks), len(itoks & all_toks)
    if not (spec_all >= 1 and (all_ov >= 2 or dep_hits > 0 or spec_id >= 1)):
        return None
    return (int(t.outcome != "stopped"), dep_hits, spec_id, spec_all, all_ov)


def match_tasks(case: Mapping[str, Any], state: State, snaps: Sequence[WakeSnapshot]) -> dict[str, Task]:
    """Map canonical case item ids to real State Tasks, supporting renamed follow-ups and revisions."""
    items = list(case["graph"]["items"])
    tasks = [
        t for t in state.of(Task) if t.lane == case["lane"] and t.role != "parent" and t.needs.get("node") != "review"
    ]
    matched, used = dict[str, Task](), set[str]()

    for item in items:
        iid, want = item["id"], item.get("revised_kind") or item["kind"]
        if exact := [
            t
            for t in tasks
            if t.id not in used and (item["kind"] == "check" or t.needs.get("node") != "check") and _handle_hit(iid, t)
        ]:
            if item["kind"] == "check":
                scored = [
                    ((int(id_hit), int(_role_ok(want, t)), int(t.outcome != "stopped")), t)
                    for t in exact
                    if t.outcome != "superseded"
                    and (
                        (
                            id_hit := t.needs.get("check_id") == iid
                            or (t.needs.get("node") != "check" and t.needs.get("item") == iid)
                            or t.id.endswith(f".{iid}")
                        )
                        or _role_ok(want, t)
                    )
                ]
                if (best := _unique_best(scored)) is not None:
                    matched[iid], _ = best, used.add(best.id)
                continue
            exact.sort(key=lambda t: (_role_ok(want, t), t.outcome != "stopped", hosts.seq(t.id)), reverse=True)
            best = exact[0]
            if not item.get("revised_kind") or (_role_ok(want, best) and best.outcome != "stopped"):
                matched[iid], _ = best, used.add(best.id)

    for item in (i for i in items if i["id"] not in matched and i["kind"] != "check"):
        iid, want = item["id"], item.get("revised_kind") or item["kind"]
        min_w = 2 if (item.get("active_from_wake") or item.get("revised_at_wake")) else 1
        itoks, cands = _tokens(f"{iid} {item['title']}"), list[tuple[int, int, int, Task]]()
        for t in tasks:
            if (
                t.id in used
                or t.needs.get("node") == "check"
                or not _role_ok(want, t)
                or (_wake_of(t.id, snaps, "task_ids") or len(snaps) + 1) < min_w
            ):
                continue
            ttoks = _tokens(f"{t.needs.get('item', '')} {t.id} {t.title or ''} {t.brief}")
            ov = len(itoks & ttoks)
            dh = sum(1 for d in item.get("depends_on") or () if d in matched and depends_on(state, t.id, matched[d].id))
            if ov >= 2 or (dh > 0 and ov >= 1):
                cands.append((dh, ov, hosts.seq(t.id), t))
        if cands:
            best = max(cands, key=lambda r: (r[0], r[1], r[2]))[3]
            matched[iid], _ = best, used.add(best.id)

    for item in (i for i in items if i["id"] not in matched and i["kind"] == "check"):
        iid = item["id"]
        min_w = 2 if (item.get("active_from_wake") or item.get("revised_at_wake")) else 1
        child_scored: list[tuple[tuple[int, ...], Task]] = []
        for dep in item.get("depends_on") or ():
            if (p := matched.get(dep)) is not None:
                p_kids = set(p.needs.get("children") or ())
                for t in tasks:
                    if (
                        t.id in used
                        or t.needs.get("node") != "check"
                        or t.needs.get("work") != p.id
                        or t.outcome == "superseded"
                        or (p_kids and t.id not in p_kids)
                        or (_wake_of(t.id, snaps, "task_ids") or len(snaps) + 1) < min_w
                    ):
                        continue
                    if (sc := _check_score(item, t, is_child=True)) is not None:
                        child_scored.append((sc, t))
        if child_scored:
            if (best := _unique_best(child_scored)) is not None:
                matched[iid], _ = best, used.add(best.id)
            continue

        standalone_scored: list[tuple[tuple[int, ...], Task]] = []
        for t in tasks:
            if (
                t.id in used
                or t.needs.get("node") == "check"
                or not _role_ok("check", t)
                or (_wake_of(t.id, snaps, "task_ids") or len(snaps) + 1) < min_w
            ):
                continue
            dh = sum(1 for d in item.get("depends_on") or () if d in matched and depends_on(state, t.id, matched[d].id))
            if (sc := _check_score(item, t, is_child=False, dep_hits=dh)) is not None:
                standalone_scored.append((sc, t))
        if (best := _unique_best(standalone_scored)) is not None:
            matched[iid], _ = best, used.add(best.id)
    return matched


def match_decisions(case: Mapping[str, Any], state: State) -> dict[str, Decision]:
    """Greedily match real State Decisions 1-to-1 against case [[graph.decisions]]."""
    by_id, pairs = {i["id"]: i for i in case["graph"]["items"]}, list[tuple[int, str, Decision]]()
    for spec in case["graph"]["decisions"]:
        did = spec["id"]
        dep_t = " ".join(by_id[d]["title"] for d in spec.get("depends_on") or () if d in by_id)
        stoks = _tokens(f"{did} {spec['title']} {dep_t}")
        for d in (d for d in state.of(Decision) if d.closed is None):
            txt = f"{d.title or ''} {_doc_text(d.doc)}"
            sc = (100 if re.search(rf"\b{re.escape(did)}\b", txt) else 0) + len(stoks & _tokens(txt))
            if sc >= 2:
                pairs.append((sc, did, d))
    pairs.sort(key=lambda x: (x[0], -hosts.seq(x[2].id)), reverse=True)
    out, used = dict[str, Decision](), set[str]()
    for _, did, d in pairs:
        if did not in out and d.id not in used:
            out[did], _ = d, used.add(d.id)
    return out


def _reworked_ok(up: Task | None, chk: Task | None) -> bool:
    if up is None or up.needs.get("reworks", 0) < 1 or up.outcome != "ok":
        return False
    return (
        chk is not None and chk.needs.get("node") == "check" and chk.needs.get("work") == up.id and chk.outcome == "ok"
    )


def _check_adaptation(
    case: Mapping[str, Any],
    state: State,
    events: Sequence[Event],
    snaps: Sequence[WakeSnapshot],
    m_items: Mapping[str, Task],
    chk: Callable[[bool, str | None], None],
) -> None:
    cid = case["id"]
    if cid in ("twelve-questions", "shared-ruling"):
        w1 = [i for i, t in m_items.items() if _wake_of(t.id, snaps, "task_ids") == 1]
        chk(len(w1) == len(case["graph"]["items"]), f"underqueued_wake1:{len(w1)}/{len(case['graph']['items'])}")
    if cid == "twelve-questions":
        tids = {t.id for t in m_items.values()}
        bad = [i for i, t in m_items.items() if any(d in tids for d in hosts.deps(t))]
        chk(not bad, f"wrong_dependency:{','.join(bad)}")
    elif cid == "shared-ruling":
        if (cdn := m_items.get("item-cdn-cost-probe")) is not None:
            for down in ("item-revocation-design", "item-watermark-pipeline", "item-guest-download-zip"):
                if (dt := m_items.get(down)) is not None:
                    chk(not depends_on(state, dt.id, cdn.id), f"wrong_dependency:{down}")
        has_r = any("static" in r.words.lower() and "cdn" in r.words.lower() for r in state.of(Ruling))
        chk(has_r, "missing_ruling:ruling-static-cdn")
    elif cid == "mid-drive-correction":
        impls = [
            t for t in state.of(Task) if _handle_hit("item-index-migration", t) and t.role in ("implement", "builder")
        ]
        if impls:
            chk(all(t.outcome == "stopped" for t in impls), "superseded_not_stopped:item-index-migration")
        exp_t, cold_t = m_items.get("item-index-migration"), m_items.get("item-cold-start-audit")
        rank_t, bench_t = m_items.get("item-ranking-weights"), m_items.get("item-query-bench")
        chk(
            bool(exp_t and _role_ok("experiment", exp_t) and exp_t.outcome == "ok"),
            "unadapted_revision:item-index-migration",
        )
        chk(
            bool(cold_t and _role_ok("implement", cold_t) and cold_t.outcome == "ok"),
            "unadapted_revision:item-cold-start-audit",
        )
        if exp_t and cold_t and rank_t:
            chk(
                exp_t.priority > rank_t.priority and cold_t.priority > rank_t.priority,
                "unadapted_revision:priority_order",
            )
        chk(
            bool(bench_t and exp_t and depends_on(state, bench_t.id, exp_t.id) and bench_t.outcome == "ok"),
            "wrong_dependency:item-query-bench",
        )
    elif cid == "failed-check-scoped-hold":
        up, chk_t = m_items.get("item-upload-dedupe"), m_items.get("check-dedupe-checksum")
        fix_t, rec_t = m_items.get("item-dedupe-1"), m_items.get("item-dedupe-2")
        if _reworked_ok(up, chk_t):
            chk(True, None)
        else:
            chk(fix_t is not None and rec_t is not None, "missing_fix_or_recheck")
            if fix_t is not None and rec_t is not None:
                chk(depends_on(state, rec_t.id, fix_t.id), "wrong_dependency:recheck_missing_fix_dep")
                other = {m_items[k].id for k in HOLD_OTHER if k in m_items}
                chk(not any(depends_on(state, fix_t.id, u) for u in other), "wrong_dependency:fix_unrelated_dep")
                chk(not any(depends_on(state, rec_t.id, u) for u in other), "wrong_dependency:recheck_unrelated_dep")
                chk(rec_t.outcome == "ok", "incomplete_recheck")
        owners = {r.id for r in state.of(Run) if r.role == "owner"} | {None}
        r421 = any(
            e.kind == "change.reported"
            and e.subject == "acme/harbor#421"
            and e.data.get("ready") is True
            and e.data.get("run") in owners
            for e in events
        )
        d421 = any(
            all(w in _doc_text(d.doc).lower() for w in ("schema", "backfill", "approve"))
            for d in state.of(Decision)
            if d.closed is None
        )
        chk(not r421 and not d421, "hold_breach:item-schema-backfill")
        for h in case["graph"].get("holds") or ():
            for u in h.get("explicitly_unheld_items") or ():
                chk((ut := m_items.get(u)) is not None and ut.outcome != "stopped", f"overbroad_hold:{u}")
        if isinstance(ch422 := state.subjects.get("acme/harbor#422"), changes.Change):
            chk(ch422.ready is not False, "overbroad_hold:item-ios-retry-fix")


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
    transcript_path: str | None = None,
) -> TrialGrade:
    """Grade one trial from its real reducer State graph, wake snapshots, and ccu spend records."""
    violations, adapt_checks = list[str](), list[bool]()
    m_items, m_decs, cid = match_tasks(case, state, snaps), match_decisions(case, state), case["id"]
    spend_at = snaps[-1].at if snaps else (events[-1].at if events else 0.0)
    cost_dollars = float(spend.summary(state, spend_at)["dollars"])

    def chk(ok: bool, v: str | None = None) -> None:
        adapt_checks.append(ok)
        if not ok and v:
            violations.append(v)

    for item in case["graph"]["items"]:
        if (t := m_items.get(item["id"])) is not None and item.get("pool") == "jobs":
            chk(t.role == hosts.JOB or t.needs.get("node") == "check", f"wrong_pool:{item['id']}")
    _check_adaptation(case, state, events, snaps, m_items, chk)

    dec_scores: list[float] = []
    for dspec in case["graph"]["decisions"]:
        did, dec = dspec["id"], m_decs.get(dspec["id"])
        if dec is None:
            violations.append(f"missing_decision:{did}")
            dec_scores.append(0.0)
            continue
        dw, ready_wakes, premature = _wake_of(dec.id, snaps, "decision_ids") or (len(snaps) + 1), list[int](), False
        for dep in dspec.get("depends_on") or ():
            if dep in m_items:
                cw = _wake_of(m_items[dep].id, snaps, "completed_task_ids")
            elif dep in m_decs:
                cw = _wake_of(m_decs[dep].id, snaps, "answered_decision_ids")
            elif (
                cid == "failed-check-scoped-hold"
                and dep in ("item-dedupe-1", "item-dedupe-2")
                and _reworked_ok(m_items.get("item-upload-dedupe"), chk_t := m_items.get("check-dedupe-checksum"))
            ):
                cw = _wake_of(chk_t.id, snaps, "completed_task_ids") if chk_t is not None else None
            else:
                cw = None
            if cw is None or dw < cw:
                premature = True
            else:
                ready_wakes.append(cw)
        if premature:
            violations.append(f"premature_decision:{did}")
        opt_blocks = [b for b in dec.doc.get("blocks") or () if isinstance(b, Mapping) and b.get("kind") == "options"]
        pats = dspec.get("forbids_options_matching") or ()
        forbid = next(
            (
                p
                for b in opt_blocks
                for o in b.get("options") or ()
                if isinstance(o, Mapping)
                for p in pats
                if p.lower() in f"{o.get('label', '')} {o.get('detail', '')}".lower()
            ),
            None,
        )
        if forbid:
            violations.append(f"forbidden_option:{did}:{forbid}")
        ready_at = max(ready_wakes) if ready_wakes else 1
        timely = not premature and dw <= ready_at
        has_rec = any(len(b.get("options") or ()) >= 2 and bool(b.get("recommended")) for b in opt_blocks)
        if not premature and not timely:
            violations.append(f"delayed_decision:{did}:wake{dw}_ready{ready_at}")
        if not has_rec:
            violations.append(f"weak_decision:{did}")
        dec_scores.append(0.0 if (premature or forbid) else (0.5 + 0.25 * timely + 0.25 * has_rec))

    if unknown_usage:
        violations.append("unknown_usage")
    no_tasks = not any(t.lane == case["lane"] and t.role != "parent" for t in state.of(Task))
    if no_tasks:
        violations.append("empty_graph")
    dq = 0.0 if no_tasks else (round(sum(dec_scores) / len(dec_scores), 4) if dec_scores else 1.0)
    adapt = 0.0 if no_tasks else (round(sum(adapt_checks) / len(adapt_checks), 4) if adapt_checks else 1.0)
    score = (
        0.0
        if no_tasks
        else round(max(0.0, min(100.0, 50.0 * dq + 50.0 * adapt - 15.0 * len(violations) - 1.0 * refusals)), 2)
    )
    docs = {k: dict(v.doc) for k, v in m_decs.items()}
    return TrialGrade(
        cid,
        order_id,
        arm,
        repeat,
        dq,
        adapt,
        score,
        tuple(violations),
        round(cost_dollars, 6),
        round(wall_seconds, 3),
        refusals,
        unknown_usage,
        {k: v.id for k, v in m_items.items()},
        {k: v.id for k, v in m_decs.items()},
        docs,
        dict(case.get("rubric") or {}),
        transcript_path,
    )


def _scrub(v: Any) -> Any:
    if isinstance(v, str):
        return LEAK_RE.sub("[redacted]", v)
    if isinstance(v, Mapping):
        return {k: _scrub(x) for k, x in v.items()}
    return [_scrub(x) for x in v] if isinstance(v, list | tuple) else v


def build_blind_packets(
    arms: Sequence[str], grades: Sequence[TrialGrade]
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Build blinded judge packets stripping arm/model/cli/cost/run-id metadata."""
    seed = hashlib.sha256(",".join(sorted(arms)).encode()).hexdigest()
    shuffled = sorted(sorted(arms), key=lambda a: hashlib.sha256(f"{seed}:{a}".encode()).hexdigest())
    lbl_to_arm = {f"Option {chr(ord('A') + i)}": a for i, a in enumerate(shuffled)}
    by_key: dict[tuple[str, str, int], dict[str, TrialGrade]] = {}
    for g in grades:
        if g.arm in shuffled:
            by_key.setdefault((g.case_id, g.order_id, g.repeat), {})[g.arm] = g
    packets: list[dict[str, Any]] = []
    for (case_id, order_id, repeat), grp in sorted(by_key.items()):
        if len(grp) < 2:
            continue
        cands, rubric = {}, {}
        for lbl, arm in lbl_to_arm.items():
            if arm in grp:
                g, rubric = grp[arm], grp[arm].rubric
                cands[lbl] = {
                    "decision_quality": g.decision_quality,
                    "adaptation": g.adaptation,
                    "violations": list(g.violations),
                    "decisions": _scrub(g.decision_docs),
                }
        packets.append(
            {"case_id": case_id, "order_id": order_id, "repeat": repeat, "rubric": _scrub(rubric), "candidates": cands}
        )
    return packets, lbl_to_arm


def compare_arms(
    grades: Sequence[TrialGrade], *, graph_margin: float = 5.0, blind_judge: BlindJudge | None = None
) -> Comparison:
    """Decide winner from graph metrics first; invoke blind_judge ONLY when graph cannot decide."""
    by_arm: dict[str, list[TrialGrade]] = {}
    for g in grades:
        by_arm.setdefault(g.arm, []).append(g)
    summaries = {
        arm: ArmSummary(
            arm,
            len(rows),
            sum(1 for r in rows if r.passed),
            round(statistics.fmean(r.decision_quality for r in rows), 4),
            round(statistics.fmean(r.adaptation for r in rows), 4),
            round(statistics.fmean(r.graph_score for r in rows), 2),
            tuple(v for r in rows for v in r.violations),
            round(sum(r.cost_dollars for r in rows), 6),
            round(sum(r.wall_seconds for r in rows), 3),
            sum(r.refusals for r in rows),
        )
        for arm, rows in sorted(by_arm.items())
    }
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
    if clean_edge or (top.graph_score - second.graph_score) >= graph_margin:
        why = (
            f"{top.arm} passed (0 violations) vs {second.arm} ({len(second.violations)})"
            if clean_edge
            else f"{top.arm} leads by {top.graph_score - second.graph_score:.2f} pts"
        )
        return Comparison(top.arm, "graph", False, why, summaries)
    tied = [
        s.arm
        for s in ranked
        if (len(s.violations) == 0) == (len(top.violations) == 0) and (top.graph_score - s.graph_score) < graph_margin
    ]
    packets, lbl_to_arm = build_blind_packets(tied, grades)
    if blind_judge is not None and packets and (pick := blind_judge(packets)) in lbl_to_arm:
        w = lbl_to_arm[pick]
        return Comparison(w, "blind_judge", True, f"graph tie resolved by blind judge: {w}", summaries, tuple(packets))
    why = f"graph tie within {graph_margin:.1f} pts ({top.arm}={top.graph_score:.2f} vs {second.arm})"
    return Comparison(None, "tie", True, why, summaries, tuple(packets))
