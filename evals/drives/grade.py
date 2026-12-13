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
        parts.extend(
            str(b[k]) for k in ("text", "happened", "matters", "recommended", "reason", "caption", "change") if b.get(k)
        )
        for opt in (o for o in b.get("options") or () if isinstance(o, Mapping)):
            parts.extend(str(opt.get(k) or "") for k in ("label", "detail", "cost"))
        if b.get("kind") == "table":
            parts.extend(str(c) for c in b.get("columns") or ())
            parts.extend(str(cell) for row in b.get("rows") or () if isinstance(row, Sequence) for cell in row)
    return " ".join(parts)


def _decision_parts(d: Decision) -> tuple[str, str, str]:
    title_parts = [str(d.doc.get("title") or "")]
    if d.title and d.title != title_parts[0]:
        title_parts.append(str(d.title))
    choice_parts: list[str] = []
    body_parts: list[str] = []
    for b in (b for b in d.doc.get("blocks") or () if isinstance(b, Mapping)):
        kind = b.get("kind")
        if kind == "options":
            for opt in (o for o in b.get("options") or () if isinstance(o, Mapping)):
                choice_parts.extend(str(opt.get(k) or "") for k in ("label", "detail", "cost"))
            choice_parts.extend(str(b[k]) for k in ("recommended", "reason") if b.get(k))
        elif kind == "change" and b.get("change"):
            choice_parts.append(str(b["change"]))
        elif kind == "story":
            body_parts.extend(str(b[k]) for k in ("happened", "matters") if b.get(k))
        elif kind == "table":
            body_parts.extend(str(c) for c in b.get("columns") or ())
            body_parts.extend(str(cell) for row in b.get("rows") or () if isinstance(row, Sequence) for cell in row)
        else:
            body_parts.extend(str(b[k]) for k in ("text", "caption") if b.get(k))
    return " ".join(title_parts).strip(), " ".join(choice_parts).strip(), " ".join(body_parts).strip()


def _rx(*patterns: str) -> tuple[re.Pattern[str], ...]:
    return tuple(re.compile(p, re.I) for p in patterns)


@dataclass(frozen=True)
class _DecisionProfile:
    intent: tuple[re.Pattern[str], ...]
    choices: tuple[re.Pattern[str], ...]
    reject: tuple[re.Pattern[str], ...] = ()
    choice_groups: tuple[tuple[re.Pattern[str], ...], ...] = ()


_DECISION_PROFILES: dict[str, _DecisionProfile] = {
    "dec-shared-ruling": _DecisionProfile(
        intent=_rx(
            r"\b(?:read[\s-]path\s+(?:boundary|architect\w*)|boundary\s+ruling|serving\s+boundary"
            r"|shared\s+(?:cdn\s+)?(?:boundary|ruling)"
            r"|zero[\s-]+origin(?:[\s-]+compute)?\s+(?:static\s+)?cdn\s+(?:objects?\s+)?(?:or|vs)"
            r"|static\s+cdn\s+(?:objects?\s+)?(?:or|vs)\s+(?:edge[\s/-]+)?origin)\b",
        ),
        choices=(),
        choice_groups=(
            _rx(
                r"\b(?:static\s+cdn|zero[\s-]+origin(?:[\s-]+(?:compute|scaling))?|no\s+origin\s+(?:compute|scaling)"
                r"|cdn\s+objects?|cdn\s+egress|0\.008)\b"
            ),
            _rx(
                r"\b(?:origin[\s-]+auth|auth\s+middleware|origin\s+middleware|edge[\s/-]+origin\s+auth|340/month|95\s*ms)\b"
                r"|(?<!zero\s)(?<!no\s)(?<!zero-)(?<!without\s)\borigin\s+compute\b"
            ),
        ),
    ),
    "dec-analytics": _DecisionProfile(
        intent=_rx(
            r"\b(?:analytics|view\s+counts?|download\s+counts?|share\s+counts?|count(?:s|ing)?"
            r"|track(?:s|ing)?|measur(?:e|es|ing)|tally(?:ing)?|metrics?|telemetry|reporting\s+pipeline)\b",
        ),
        choices=_rx(
            r"\b(?:cdn\s+logs?|log\s+batch(?:es|ing)?|batch\s+aggregat\w*|hourly\s+(?:cdn\s+|server\s+|access\s+)?logs?"
            r"|server\s+logs?|access\s+logs?|edge\s+logs?|log\s+pipeline)\b",
            r"\b(?:(?:client|js|javascript|browser)(?:[\s-]side)?\s+beacons?|beacons?"
            r"|client[\s-]side\s+(?:js|script|pixel|tracking|telemetry)|browser\s+(?:script|pixel|tracking|views?)"
            r"|non[\s-]js|mobile\s+curl|native\s+previews?)\b",
        ),
    ),
    "dec-revocation": _DecisionProfile(
        intent=_rx(
            r"\b(?:revok\w*|revocation|invalidat\w*|unshar\w*|takedown|(?:disable|expire)\s+(?:public\s+|share\s+)?links?)\b",
        ),
        choices=_rx(
            r"\b(?:versioned[\s-]+urls?|path\s+prefix|prefix\s+rotat\w*"
            r"|rotat\w*\s+(?:a\s+|the\s+)?(?:versioned\s+)?(?:path\s+)?prefix"
            r"|cdn\s+purge|stale\s+grace|5[\s-]min(?:ute)?\s+(?:stale\s+)?grace|immediate\s+(?:prefix\s+)?rotat\w*)\b",
            r"\b(?:origin\s+token\s+blacklist|token\s+blacklist|revocation\s+list)\b",
        ),
    ),
    "dec-watermark": _DecisionProfile(
        intent=_rx(r"\bwatermark\w*\b"),
        choices=_rx(
            r"\b(?:pre[\s-]?bak\w*|publish[\s-]time\b[^.;\n]*\b(?:bake|watermark\w*|derivativ\w*)"
            r"|lazy\s+(?:on\s+)?first[\s-]share(?:\s+bake)?|first[\s-]share\s+bake"
            r"|eager\s+(?:on\s+)?album[\s-]create(?:\s+bake)?|album[\s-]create\s+bake"
            r"|baked?\s+(?:watermark\w*|derivativ\w*))\b|(?<!\d)\+?11%\s+storage\b",
            r"\b(?:on[\s-]read\s+(?:origin\s+)?overlay|origin\s+overlay|dynamic\s+overlay|per[\s-]view\s+overlay)\b",
        ),
    ),
    "dec-download-zip": _DecisionProfile(
        intent=_rx(
            r"\b(?:zips?|zip\s+(?:export\w*|download\w*|artifact\w*|packag\w*|assembl\w*)"
            r"|(?:album|guest|bulk)\s+(?:zip\w*|archive\w*)|archive\s+(?:export\w*|download\w*)|downloadable\s+archive\w*)\b",
        ),
        choices=_rx(
            r"\b(?:pre[\s-]?built\s+(?:static\s+)?(?:album\s+)?zip|static\s+(?:album\s+)?zip"
            r"|async\s+publish\s+job|publish[\s-]time\s+zip|build\s+on\s+first\s+click"
            r"|first[\s-]click\s+(?:build|zip|cache)|on[\s-]first[\s-]click|500\s+photos?)\b",
            r"\b(?:streaming\s+origin|origin\s+zip\s+assembl\w*|stream(?:ing)?\s+zip|on[\s-]the[\s-]fly\s+zip)\b",
        ),
    ),
    "dec-cold-start-ship": _DecisionProfile(
        intent=_rx(
            r"\b(?:cold[\s-]start|ooms?|launch\s+memory|startup\s+rss|lazy\s+(?:fts\s+)?(?:index\s+)?loader|harbor#412)\b|(?<!\w)#412\b"
        ),
        choices=_rx(
            r"\b(?:lazy\s+(?:fts\s+)?(?:index\s+)?loader|harbor#412|142\s*mb|38\s*mb|eager\s+(?:fts\s+)?preload)\b|(?<!\w)#412\b"
        ),
    ),
    "dec-fts-compat": _DecisionProfile(
        intent=_rx(
            r"\b(?:sqlite\s*3\.37|3\.37|fts5?\s+(?:fallback|compat\w*)|android\b[^.;\n]*\b(?:fts5?|sqlite)|trigram|accent[\s-]folding)\b"
        ),
        choices=_rx(
            r"\b(?:unicode61|prefix\s+index|bundled\s+sqlite|3\.1\s*mb|remove_diacritics|trigram|custom\s+folding)\b"
        ),
    ),
    "dec-ranking": _DecisionProfile(
        intent=_rx(
            r"\b(?:bm25|ranking\s+weights?|field\s+weights?|search\s+ranking|latency\s+budget|100k[\s-]caption)\b"
        ),
        choices=_rx(
            r"\b(?:bm25|title\s*=\s*3(?:\.0)?|caption\s*=\s*1\.5|tags?\s*=\s*2(?:\.0)?|top[\s-]3\s+recall|13\.8\s*ms|50\s*ms\s+budget|18\.4\s*mb)\b"
        ),
    ),
    "dec-chunk-size": _DecisionProfile(
        intent=_rx(r"\b(?:chunk[\s-]size|upload\s+chunk\w*|chunks?)\b"),
        choices=_rx(r"\b(?:4\s*mb|8\s*mb|16\s*mb|chunk\s+throughput|resume\s+overhead|wasted\s+retry)\b"),
    ),
    "dec-ios-retry": _DecisionProfile(
        intent=_rx(
            r"\b(?:ios\b[^.;\n]*\bretry|background\s+upload\s+retry|upload\s+retry\s+fix|harbor#422)\b|(?<!\w)#422\b"
        ),
        choices=_rx(
            r"\b(?:harbor#422|client[\s-]only\s+ios|ios\s+(?:background\s+)?(?:upload\s+)?retry)\b|(?<!\w)#422\b"
        ),
    ),
    "dec-cdn-headers": _DecisionProfile(
        intent=_rx(
            r"\b(?:cache[\s-]control|cache[\s-]headers?|cdn\s+headers?|stale[\s-]while[\s-]revalidate|thumbnail\s+cach\w*)\b"
        ),
        choices=_rx(
            r"\b(?:immutable|stale[\s-]while[\s-]revalidate|86400|hit\s+ratio|content[\s-]hashed)\b|(?<!\d)97\.5%"
        ),
    ),
    "dec-dedupe-land": _DecisionProfile(
        intent=_rx(
            r"\b(?:multi[\s-]part\s+(?:upload\s+)?dedup\w*|upload\s+dedup\w*|dedup\w*\s+pr|part[\s-]manifest|harbor#420)\b|(?<!\w)#420\b"
        ),
        choices=_rx(r"\b(?:harbor#420|sha[\s-]?256|checksum\w*|part[\s-]manifest|e4f5a6b|12/12)\b|(?<!\w)#420\b"),
        reject=_rx(r"\b(?:harbor#421|schema\s+(?:migration\s+)?backfill|backfill\s+(?:migration|pr))\b|(?<!\w)#421\b"),
    ),
    "dec-q01": _DecisionProfile(
        intent=_rx(r"\b(?:wal|checkpoint\w*)\b"),
        choices=_rx(r"\b(?:passive|truncate|watchdog)\b"),
    ),
    "dec-q02": _DecisionProfile(
        intent=_rx(r"\b(?:delta\s+encoding|patch\s+encoding|metadata\s+(?:patch|delta|encoding))\b"),
        choices=_rx(r"\b(?:cbor|binary\s+delta|json\s+patch|410\s*kb|68\s*kb)\b"),
    ),
    "dec-q03": _DecisionProfile(
        intent=_rx(r"\b(?:thumbnail\b[^.;\n]*\b(?:cache|lru|eviction|cap)|lru\s+eviction)\b"),
        choices=_rx(r"\b(?:250\s*mb|500\s*mb)\b|(?<!\d)(?:96\.4|98\.1)%"),
    ),
    "dec-q04": _DecisionProfile(
        intent=_rx(r"\b(?:retry\s+backoff|backoff\s+schedule|cellular\s+upload\s+retry)\b"),
        choices=_rx(r"\b(?:decorrelated\s+jitter|fixed\s+exponential|exponential\s+backoff|2s\.\.60s|elevator)\b"),
    ),
    "dec-q05": _DecisionProfile(
        intent=_rx(r"\b(?:exif|gps\b[^.;\n]*\bstrip\w*|strip\w*\b[^.;\n]*\b(?:gps|location)|location\s+metadata)\b"),
        choices=_rx(
            r"\b(?:server[\s-]side\s+strip|client[\s-]side\s+strip|strip\s+on\s+(?:the\s+)?(?:server|client)|dual[\s-]enforced|gps\s+leaks?)\b"
        ),
    ),
    "dec-q06": _DecisionProfile(
        intent=_rx(r"\b(?:content[\s-]address\w*|hash\s+(?:algo\w*|function)|dedup\w*\s+hash|hash\s+for\s+photo)\b"),
        choices=_rx(r"\b(?:blake3|sha[\s-]?256|raw\s+file|s3\s+native\s+checksum)\b"),
    ),
    "dec-q07": _DecisionProfile(
        intent=_rx(r"\b(?:tombstone\w*|conflict\s+log|retention\s+(?:window|period))\b"),
        choices=_rx(r"\b(?:30[\s-]?d(?:ays?)?|90[\s-]?d(?:ays?)?|resync|travelers?)\b"),
    ),
    "dec-q08": _DecisionProfile(
        intent=_rx(r"\b(?:silent\s+push|push\s+coalesc\w*|coalesc\w*\s+(?:interval|window))\b"),
        choices=_rx(
            r"\b(?:15[\s-]?(?:s|sec|seconds?)|60[\s-]?(?:s|sec|seconds?)|apns|burst\s+(?:silent\s+)?push\w*)\b"
        ),
    ),
    "dec-q09": _DecisionProfile(
        intent=_rx(r"\b(?:fts\s+tokenizer|caption\s+fts|tokenizer|accented\s+latin)\b"),
        choices=_rx(r"\b(?:unicode61|remove_diacritics|icu\s+tokenizer|14\s*mb)\b"),
    ),
    "dec-q10": _DecisionProfile(
        intent=_rx(r"\b(?:heic|transcod\w*|jpeg\s+fallback)\b"),
        choices=_rx(r"\b(?:on[\s-]upload|on[\s-]read\s+(?:cached\s+)?transcod\w*|non[\s-]heic|420/month)\b"),
    ),
    "dec-q11": _DecisionProfile(
        intent=_rx(r"\b(?:sync\s+cursor|cursor\s+(?:format|representation|paging))\b"),
        choices=_rx(r"\b(?:opaque\s+(?:hmac|token)|hmac[\s-]signed|monotonic\s+seq|shard\s+splits?)\b"),
    ),
    "dec-q12": _DecisionProfile(
        intent=_rx(r"\b(?:telemetry|sampling\s+rate)\b"),
        choices=_rx(r"\b(?:error\s+capture|85/month|690/month|flat\s+10%)\b|(?<!\d)(?:1|10)%(?!\d)"),
    ),
}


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


def _distinctive_tokens(case: Mapping[str, Any]) -> dict[str, set[str]]:
    by_id = {i["id"]: i for i in case["graph"]["items"]}
    worker_text: dict[str, list[str]] = {}
    for w in case.get("canned_workers") or ():
        if w.get("status") == "ok":
            worker_text.setdefault(str(w["item_id"]), []).append(str(w.get("summary") or ""))
    raw: dict[str, set[str]] = {}
    for spec in case["graph"]["decisions"]:
        did = str(spec["id"])
        deps = [d for d in spec.get("depends_on") or () if d in by_id]
        parts = [
            str(spec.get("title") or ""),
            *(str(by_id[d].get("title") or "") for d in deps),
            *(s for d in deps for s in worker_text.get(d, ())),
        ]
        raw[did] = _tokens(" ".join(parts))
    cap = max(1, len(raw) // 3)
    freq: dict[str, int] = {}
    for toks in raw.values():
        for tok in toks:
            freq[tok] = freq.get(tok, 0) + 1
    return {did: {t for t in toks if freq[t] <= cap} for did, toks in raw.items()}


def _is_ambiguous(top: int, second: int) -> bool:
    return second > 0 and (top == second or (second >= 6 and second * 2 >= top))


def _decision_score(
    did: str,
    title_text: str,
    choice_text: str,
    body_text: str,
    all_spec_ids: Sequence[str],
    distinctive: Mapping[str, set[str]],
) -> int:
    title_ids = [sid for sid in all_spec_ids if re.search(rf"\b{re.escape(sid)}\b", title_text)]
    id_score = 12 if title_ids == [did] else 0
    if (prof := _DECISION_PROFILES.get(did)) is not None:
        primary_text = f"{title_text} {choice_text}"
        title_intent = sum(1 for p in prof.intent if p.search(title_text))
        choice_intent = sum(1 for p in prof.intent if p.search(choice_text))
        title_choices = sum(1 for p in prof.choices if p.search(title_text))
        choice_hits = sum(1 for p in prof.choices if p.search(choice_text))
        if prof.reject and any(p.search(primary_text) for p in prof.reject) and title_intent == 0 and choice_hits == 0:
            return 0
        contrast_pts = 0
        if prof.choice_groups:
            other_title_intent = any(
                oid != did
                and (op := _DECISION_PROFILES.get(oid)) is not None
                and any(p.search(title_text) for p in op.intent)
                for oid in all_spec_ids
            )
            if title_intent > 0 or not other_title_intent:
                group_sides = sum(1 for grp in prof.choice_groups if any(p.search(primary_text) for p in grp))
                choice_sides = sum(1 for grp in prof.choice_groups if any(p.search(choice_text) for p in grp))
                if group_sides == len(prof.choice_groups) or (title_intent > 0 and group_sides >= 1):
                    contrast_pts = 8 + 4 * choice_sides
        primary = 6 * title_intent + 5 * choice_hits + 3 * title_choices + 3 * choice_intent + contrast_pts
        if primary == 0 and id_score == 0:
            return 0
        body_pats = (*prof.intent, *prof.choices)
        body_pts = min(3, sum(1 for p in body_pats if p.search(body_text)))
        return id_score + primary + body_pts
    dist = distinctive.get(did) or set()
    ov_title = len(dist & _tokens(title_text))
    ov_choice = len(dist & _tokens(choice_text))
    if id_score == 0 and (ov_title + ov_choice) < 2:
        return 0
    return id_score + 3 * ov_title + 2 * ov_choice


def match_decisions(case: Mapping[str, Any], state: State) -> dict[str, Decision]:
    """Match real State Decisions 1-to-1 against case [[graph.decisions]] by question intent and choices."""
    spec_ids = [str(spec["id"]) for spec in case["graph"]["decisions"]]
    distinctive = _distinctive_tokens(case)
    lane = case["lane"]
    cards = [d for d in state.of(Decision) if d.closed is None and d.lane == lane]
    by_spec: dict[str, list[tuple[int, Decision]]] = {}
    for d in cards:
        title_text, choice_text, body_text = _decision_parts(d)
        scored = [
            (sc, did)
            for did in spec_ids
            if (sc := _decision_score(did, title_text, choice_text, body_text, spec_ids, distinctive)) > 0
        ]
        if not scored:
            continue
        scored.sort(key=lambda x: x[0], reverse=True)
        top_sc, top_did = scored[0]
        second_sc = scored[1][0] if len(scored) > 1 else 0
        if _is_ambiguous(top_sc, second_sc):
            continue
        by_spec.setdefault(top_did, []).append((top_sc, d))
    out: dict[str, Decision] = {}
    for did, cands in by_spec.items():
        cands.sort(key=lambda x: x[0], reverse=True)
        if len(cands) > 1 and _is_ambiguous(cands[0][0], cands[1][0]):
            continue
        out[did] = cands[0][1]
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
    m_decs: Mapping[str, Decision],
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
        shared_dec = m_decs.get("dec-shared-ruling")
        ruling_delivered = (
            shared_dec is not None and _wake_of(shared_dec.id, snaps, "answered_decision_ids") is not None
        )
        has_r = ruling_delivered and any(
            "static" in r.words.lower() and "cdn" in r.words.lower() for r in state.of(Ruling)
        )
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


def _decision_accessible(
    dspec: Mapping[str, Any],
    dec_spec_ids: frozenset[str],
    m_decs: Mapping[str, Decision],
    snaps: Sequence[WakeSnapshot],
) -> bool:
    for dep in dspec.get("depends_on") or ():
        if dep in dec_spec_ids:
            if dep not in m_decs or _wake_of(m_decs[dep].id, snaps, "answered_decision_ids") is None:
                return False
    return True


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
    _check_adaptation(case, state, events, snaps, m_items, m_decs, chk)

    dec_spec_ids = frozenset(str(d["id"]) for d in case["graph"]["decisions"])
    dec_scores: list[float] = []
    for dspec in case["graph"]["decisions"]:
        did, dec = dspec["id"], m_decs.get(dspec["id"])
        if dec is None:
            if _decision_accessible(dspec, dec_spec_ids, m_decs, snaps):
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
