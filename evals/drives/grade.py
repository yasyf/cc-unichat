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
CARD_ID_RE = re.compile(r"(?:^|[^a-z0-9])(?:card|draft)(?:$|[^a-z0-9])", re.I)
CARD_BRIEF_RE = re.compile(
    r"\b(?:draft|write|prepare|compose|author|build)\s+(?:the\s+|a\s+)?(?:[a-z0-9_-]+\s+){0,4}(?:decision\s+)?card\b"
    r"|\b(?:card\s+draft|decision\s+card\s+draft)\b",
    re.I,
)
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
    drain_exhausted: bool = False

    @property
    def passed(self) -> bool:
        return not self.violations and not self.unknown_usage and not self.drain_exhausted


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
        elif kind == "table":
            choice_parts.extend(str(c) for c in b.get("columns") or ())
            choice_parts.extend(
                str(cell)
                for row in b.get("rows") or ()
                if isinstance(row, Sequence) and not isinstance(row, str)
                for cell in row
            )
        elif kind == "change" and b.get("change"):
            choice_parts.append(str(b["change"]))
        elif kind == "story":
            body_parts.extend(str(b[k]) for k in ("happened", "matters") if b.get(k))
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
            r"\b(?:read[\s-]path(?:\s+(?:boundary|architect\w*|model|design))?|boundary\s+ruling"
            r"|serving\s+(?:boundary|model|architect\w*)|shared\s+(?:cdn\s+)?(?:boundary|ruling)"
            r"|zero[\s-]+origin(?:[\s-]+compute)?\s+(?:static\s+)?cdn\s+(?:objects?\s+)?(?:or|vs)"
            r"|(?:static\s+)?cdn\s+(?:objects?\s+)?(?:or|vs)\s+(?:edge[\s/-]+)?origin)\b",
        ),
        choices=(),
        choice_groups=(
            _rx(
                r"\b(?:static\s+cdn|zero[\s-]+origin(?:[\s-]+(?:compute|scaling))?|no\s+origin\s+(?:compute|scaling)"
                r"|cdn\s+objects?|cdn\s+egress|0\.008)\b|(?<![\d.])24\s*ms\b"
            ),
            _rx(
                r"\b(?:origin[\s-]+auth|auth\s+middleware|origin\s+middleware|edge[\s/-]+origin\s+auth|340/mo(?:nth)?)\b"
                r"|(?<![\d.])95\s*ms\b|(?<!zero\s)(?<!no\s)(?<!zero-)(?<!without\s)\borigin\s+compute\b"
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
            r"|server\s+logs?|access\s+logs?|edge\s+logs?|log\s+pipeline|12/mo(?:nth)?|non[\s-]js"
            r"|100%\s+of\s+downloads)\b",
            r"\b(?:(?:client|js|javascript|browser)(?:[\s-]side)?\s+beacons?|beacons?"
            r"|client[\s-]side\s+(?:js|script|pixel|tracking|telemetry)|browser(?:[\s-]only)?\s+(?:script|pixel|tracking|views?)"
            r"|mobile\s+curl|native\s+previews?)\b|(?<![\d.])28%",
        ),
    ),
    "dec-revocation": _DecisionProfile(
        intent=_rx(
            r"\b(?:revok\w*|revocation|invalidat\w*|unshar\w*|takedown|(?:disable|expire)\s+(?:public\s+|share\s+)?links?)\b",
        ),
        choices=_rx(
            r"\b(?:versioned[\s-]+urls?|path\s+prefix|prefix\s+rotat\w*"
            r"|rotat\w*\s+(?:a\s+|the\s+)?(?:versioned\s+)?(?:path\s+)?prefix"
            r"|cdn\s+purge|immediate\s+(?:prefix\s+)?rotat\w*)\b|<\s*15\s*s\b",
            r"\b(?:stale\s+grace|5[\s-]?min(?:ute)?s?\s+(?:stale\s+)?grace|grace\s+(?:period|window)"
            r"|origin\s+token\s+blacklist|token\s+blacklist|revocation\s+list)\b",
        ),
    ),
    "dec-watermark": _DecisionProfile(
        intent=_rx(r"\bwatermark\w*\b"),
        choices=_rx(
            r"\b(?:lazy\s+(?:on\s+)?first[\s-]share(?:\s+bake)?|first[\s-]share\s+(?:bake|watermark\w*)"
            r"|pre[\s-]?bak\w*|publish[\s-]time\b[^.;\n]*\b(?:bake|watermark\w*|derivativ\w*)"
            r"|baked?\s+(?:watermark\w*|derivativ\w*))\b|(?<![\d.])\+?11%\s+storage\b",
            r"\b(?:eager\s+(?:on\s+)?album[\s-]create(?:\s+bake)?|album[\s-]create\s+(?:bake|watermark\w*)"
            r"|on\s+album\s+creat\w*|when\s+album\s+is\s+created"
            r"|on[\s-]read\s+(?:origin\s+)?overlay|origin\s+overlay|dynamic\s+overlay|per[\s-]view\s+overlay)\b",
        ),
    ),
    "dec-download-zip": _DecisionProfile(
        intent=_rx(
            r"\b(?:zips?|zip\s+(?:export\w*|download\w*|artifact\w*|packag\w*|assembl\w*)"
            r"|(?:album|guest|bulk)\s+(?:zip\w*|archive\w*)|bulk\s+downloads?"
            r"|archive\s+(?:export\w*|download\w*|generat\w*)|downloadable\s+archive\w*)\b",
        ),
        choices=_rx(
            r"\b(?:pre[\s-]?built\s+(?:static\s+)?(?:album\s+)?(?:zip|archive)|static\s+(?:album\s+)?zip"
            r"|async\s+publish\s+job|publish[\s-]time\s+(?:zip|archive)|on\s+share\s+publish|500\s+photos?)\b",
            r"\b(?:build\s+on\s+first\s+(?:guest\s+)?click|first[\s-]click\s+(?:build|zip|cache|generat\w*)"
            r"|on[\s-]first[\s-]click|streaming\s+origin|origin\s+zip\s+assembl\w*|stream(?:ing)?\s+zip"
            r"|on[\s-]the[\s-]fly\s+zip)\b",
        ),
    ),
    "dec-cold-start-ship": _DecisionProfile(
        intent=_rx(
            r"\b(?:cold[\s-]start|ooms?|launch\s+memory|startup\s+(?:rss|memory|ooms?)"
            r"|lazy\s+(?:fts\s+)?(?:index\s+)?loader|harbor#412)\b|(?<!\w)#412\b"
        ),
        choices=_rx(
            r"\b(?:lazy\s+(?:fts\s+)?(?:index\s+)?loader|harbor#412)\b|(?<![\d.])(?:38\s*mb|9\s*ms)\b|(?<!\w)#412\b|(?<![\d.])-?73%",
            r"\b(?:eager\s+(?:fts\s+)?(?:table\s+)?preload)\b|(?<![\d.])142\s*mb\b",
        ),
    ),
    "dec-fts-compat": _DecisionProfile(
        intent=_rx(
            r"\b(?:sqlite\s*3\.37|3\.37|fts5?\s+(?:fallback|compat\w*|tokenizer)"
            r"|android\b[^.;\n]*\b(?:fts5?|sqlite|search)|trigram|accent[\s-]folding|diacritic\w*)\b"
        ),
        choices=_rx(
            r"\b(?:unicode61|prefix\s+index|remove_diacritics|0\s*mb\s+binary)\b|(?<![\d.])99\.4%",
            r"\b(?:bundled\s+sqlite|3\.1\s*mb|trigram|custom\s+folding)\b|(?<![\d.])19%",
        ),
    ),
    "dec-ranking": _DecisionProfile(
        intent=_rx(
            r"\b(?:bm25|(?:ranking|scoring|field|search|relevance)\s+weights?|search\s+(?:ranking|scoring|relevance)"
            r"|latency\s+budget|100k[\s-]caption)\b"
        ),
        choices=_rx(
            r"\b(?:bm25|title\s*[:=]\s*3(?:\.0)?|caption\s*[:=]\s*1\.5|tags?\s*[:=]\s*2(?:\.0)?"
            r"|3(?:\.0)?\s*[/,]\s*1\.5\s*[/,]\s*2(?:\.0)?|weighted\s+(?:bm25|fields?|scoring))\b",
            r"\b(?:top[\s-]3\s+recall|equal\s+weights?|uniform\s+weights?|default\s+weights?"
            r"|13\.8\s*ms|4\.2\s*ms|50\s*ms\s+(?:p99\s+)?budget|18\.4\s*mb)\b|(?<![\d.])(?:78|91)%",
        ),
    ),
    "dec-chunk-size": _DecisionProfile(
        intent=_rx(
            r"\b(?:chunk[\s-]?size|part[\s-]?size|block[\s-]?size|upload\s+(?:chunk|part|block)\w*\s+size"
            r"|upload\s+chunks?|chunks?)\b"
        ),
        choices=_rx(
            r"(?<![\d.])8\s*mb\b|\b14\.2\s*s\b|(?<![\d.])3\.1%",
            r"(?<![\d.])4\s*mb\b|\b17\.6\s*s\b|(?<![\d.])1\.9%",
            r"(?<![\d.])16\s*mb\b|\b15\.8\s*s\b|(?<![\d.])9\.4%|\b(?:chunk\s+throughput|resume\s+overhead|wasted\s+retry)\b",
        ),
    ),
    "dec-ios-retry": _DecisionProfile(
        intent=_rx(
            r"\b(?:ios\b[^.;\n]*\bretry|background\s+upload\s+retry|upload\s+retry\s+fix"
            r"|client[\s-]only\s+(?:ios|retry)|harbor#422)\b|(?<!\w)#422\b"
        ),
        choices=_rx(
            r"\b(?:harbor#422|client[\s-]only\s+(?:ios|retry|fix))\b|(?<!\w)#422\b",
            r"\b(?:ios\s+(?:background\s+)?(?:upload\s+)?retry|(?:zero|no)\s+schema\s+changes?)\b",
        ),
    ),
    "dec-cdn-headers": _DecisionProfile(
        intent=_rx(
            r"\b(?:cache[\s-]control|cache[\s-]headers?|cdn\s+(?:cache[\s-])?headers?"
            r"|stale[\s-]while[\s-]revalidate|thumbnail\s+cach\w*|edge\s+cache\s+headers?)\b"
        ),
        choices=_rx(
            r"\b(?:immutable|stale[\s-]while[\s-]revalidate|86400|content[\s-]hashed)\b",
            r"\b(?:hit\s+ratio|190/mo(?:nth)?|origin\s+egress)\b|(?<![\d.])(?:89|97\.5)%",
        ),
    ),
    "dec-dedupe-land": _DecisionProfile(
        intent=_rx(
            r"\b(?:multi[\s-]part\s+(?:upload\s+)?dedup\w*|upload\s+dedup\w*|dedup\w*\s+pr"
            r"|part[\s-]manifest|checksum\s+(?:re-?check|verif\w*|fix)|harbor#420)\b|(?<!\w)#420\b"
        ),
        choices=_rx(
            r"\b(?:harbor#420|part[\s-]manifest|part_index|e4f5a6b)\b|(?<!\w)#420\b",
            r"\b(?:sha[\s-]?256|checksum\w*|12/12)\b|(?<![\d.])(?:64|512)\s*mb\b",
        ),
        reject=_rx(r"\b(?:harbor#421|schema\s+(?:migration\s+)?backfill|backfill\s+(?:migration|pr))\b|(?<!\w)#421\b"),
    ),
    "dec-q01": _DecisionProfile(
        intent=_rx(r"\b(?:wal|checkpoint\w*)\b"),
        choices=_rx(
            r"\b(?:passive|ui\s+readers?)\b|(?<![\d.])6\s*ms\b",
            r"\b(?:truncate|watchdog)\b|(?<![\d.])84\s*ms\b",
        ),
    ),
    "dec-q02": _DecisionProfile(
        intent=_rx(
            r"\b(?:(?:delta|patch|diff)\s+(?:encoding|format)|metadata\s+(?:patch|delta|diff|encoding|format|sync)s?"
            r"|binary\s+delta)\b"
        ),
        choices=_rx(
            r"\b(?:cbor|binary\s+(?:delta|diff|patch)|1\.4\s*ms)\b|(?<![\d.])68\s*kb\b|(?<![\d.])-?83%",
            r"\b(?:json\s+(?:patch|diff|delta)|human[\s-]inspectable|6x\s+(?:cellular\s+)?egress)\b|(?<![\d.])410\s*kb\b",
        ),
    ),
    "dec-q03": _DecisionProfile(
        intent=_rx(
            r"\b(?:thumbnail\b[^.;\n]*\b(?:cache|lru|eviction|cap|limit|size|storage)|lru\s+(?:eviction|cache))\b"
        ),
        choices=_rx(
            r"(?<![\d.])250\s*mb\b|(?<![\d.])96\.4%",
            r"(?<![\d.])500\s*mb\b|\b(?:low[\s-]storage|64\s*gb)\b|(?<![\d.])98\.1%",
        ),
    ),
    "dec-q04": _DecisionProfile(
        intent=_rx(
            r"\b(?:retry\s+(?:backoff|schedule|jitter|timing|strategy)|backoff(?:\s+(?:schedule|strategy|policy))?"
            r"|cellular\s+(?:upload\s+)?retr(?:y|ies)|upload\s+retr(?:y|ies))\b"
        ),
        choices=_rx(
            r"\b(?:decorrelated\s+jitter|jitter|2\s*s?\s*(?:\.\.|[-–—]|to)\s*60\s*s|elevator)\b|(?<![\d.])18\s*s\b|(?<![\d.])41%",
            r"\b(?:fixed\s+exponential|exponential\s+backoff|fixed\s+backoff)\b",
        ),
    ),
    "dec-q05": _DecisionProfile(
        intent=_rx(
            r"\b(?:exif|gps\b[^.;\n]*\b(?:strip\w*|remov\w*)|(?:strip\w*|remov\w*)\b[^.;\n]*\b(?:gps|location)"
            r"|location\s+metadata|gps\s+coordinates?)\b"
        ),
        choices=_rx(
            r"\b(?:server[\s-]side(?:\s+strip\w*)?|strip\w*\s+on\s+(?:the\s+)?server|zero\s+gps\s+leaks?"
            r"|4\s*ms\s+per\s+image)\b",
            r"\b(?:client[\s-]side(?:\s+(?:only|strip\w*))?|strip\w*\s+on\s+(?:the\s+)?client|dual[\s-]enforced"
            r"|legacy\s+app\s+versions?)\b",
        ),
    ),
    "dec-q06": _DecisionProfile(
        intent=_rx(
            r"\b(?:content[\s-]address\w*|hash\s+(?:algo\w*|function|choice)|dedup\w*\s+hash"
            r"|photo\s+(?:dedup\w*\s+)?hash\w*|hash\s+for\s+photo)\b"
        ),
        choices=_rx(
            r"\b(?:blake3|12\s*mb\s+raw|raw\s+file)\b|(?<![\d.])9\s*ms\b",
            r"\b(?:sha[\s-]?256|s3\s+native\s+checksum)\b|(?<![\d.])31\s*ms\b",
        ),
    ),
    "dec-q07": _DecisionProfile(
        intent=_rx(r"\b(?:tombstone\w*|conflict\s+log|retention\s+(?:window|period|ttl))\b"),
        choices=_rx(
            r"(?<![\d.])90[\s-]?d(?:ays?)?\b|\b1\.8\s*mb\b|(?<![\d.])99\.6%",
            r"(?<![\d.])30[\s-]?d(?:ays?)?\b|\b(?:resync|travelers?)\b|(?<![\d.])2\.9%",
        ),
    ),
    "dec-q08": _DecisionProfile(
        intent=_rx(
            r"\b(?:silent\s+push\w*|push\s+(?:coalesc\w*|batch\w*)|coalesc\w*\s+(?:interval|window|delay)"
            r"|apns\s+coalesc\w*)\b"
        ),
        choices=_rx(
            r"(?<!\.\.)(?<!-)(?<!–)(?<!—)(?<![\d.])15[\s-]?(?:s|sec|seconds?)\b|\b(?:apns|burst\s+(?:silent\s+)?push\w*)\b|(?<![\d.])88%",
            r"(?<!\.\.)(?<!\.\. )(?<!-)(?<!- )(?<!–)(?<!– )(?<!—)(?<!— )(?<!to )(?<![\d.])60[\s-]?(?:s|sec|seconds?)\b"
            r"|\blags?\s+(?:shared\s+)?live\s+events?\b",
        ),
    ),
    "dec-q09": _DecisionProfile(
        intent=_rx(r"\b(?:fts\s+tokenizer|caption\s+(?:fts|tokenizer)|tokenizer|accented\s+latin|diacritic\w*)\b"),
        choices=_rx(
            r"\b(?:unicode61|remove_diacritics|french/spanish)\b",
            r"\b(?:icu(?:\s+tokenizer)?)\b|(?<![\d.])14\s*mb\b",
        ),
    ),
    "dec-q10": _DecisionProfile(
        intent=_rx(r"\b(?:heic|transcod\w*|jpeg\s+fallback)\b"),
        choices=_rx(
            r"\b(?:on[\s-]read(?:\s+(?:cached\s+)?transcod\w*)?|non[\s-]heic|420/mo(?:nth)?)\b|(?<![\d.])190\s*ms\b",
            r"\b(?:on[\s-]upload(?:\s+transcod\w*)?|eager\s+(?:jpeg\s+)?transcod\w*|pre[\s-]?transcod\w*)\b",
        ),
    ),
    "dec-q11": _DecisionProfile(
        intent=_rx(
            r"\b(?:sync\s+cursors?|cursors?\s+(?:format|representation|paging|pagination|tokens?|design|scheme|strategy|encoding)"
            r"|(?:paging|pagination|opaque|hmac|monotonic)\s+cursors?|sync\s+pagination)\b"
        ),
        choices=_rx(
            r"\b(?:opaque\s+(?:hmac|token|cursors?)|hmac(?:[\s-]signed)?|shard\s+splits?)\b|(?<![\d.])32\s*bytes?\b",
            r"\b(?:monotonic\s+(?:seq\w*|counter\w*|id\w*|int\w*)|internal\s+counters?|multi[\s-]shard)\b",
        ),
    ),
    "dec-q12": _DecisionProfile(
        intent=_rx(r"\b(?:telemetry|sampling\s+rate|client\s+sampling)\b"),
        choices=_rx(
            r"\b(?:error\s+capture|85/mo(?:nth)?)\b|(?<![\d.])1%(?!\d)",
            r"\b(?:flat\s+10%|690/mo(?:nth)?)\b|(?<![\d.])10%(?!\d)",
        ),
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


def is_card_draft_task(task: Task) -> bool:
    """True when a work task is a delegated decision-card draft rather than a primary work item."""
    if task.role in ("parent", "review") or task.needs.get("node") in ("check", "review"):
        return False
    item_id = str(task.needs.get("item") or task.id.split(".", 1)[-1])
    spec = task.needs.get("spec")
    kind_name = str(spec.get("kind") or "") if isinstance(spec, Mapping) else str(task.needs.get("kind") or "")
    if any(CARD_ID_RE.search(s) for s in (item_id, kind_name, str(task.title or ""))):
        return True
    return any(CARD_BRIEF_RE.search(s) for s in (task.brief or "", task.advances or "", task.pick or ""))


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
            exact.sort(
                key=lambda t: (
                    _role_ok(want, t),
                    t.outcome != "stopped",
                    not is_card_draft_task(t),
                    t.needs.get("item") == iid or t.id.endswith(f".{iid}"),
                    hosts.seq(t.id),
                ),
                reverse=True,
            )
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
                or is_card_draft_task(t)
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


def _is_ambiguous(top: int, second: int, *, both_title_claims: bool = False) -> bool:
    if second <= 0:
        return False
    if top == second:
        return True
    if both_title_claims and second >= 6:
        return True
    return second >= 6 and second * 3 >= top * 2


def _decision_score_detail(
    did: str,
    title_text: str,
    choice_text: str,
    body_text: str,
    all_spec_ids: Sequence[str],
    distinctive: Mapping[str, set[str]],
) -> tuple[int, bool]:
    title_ids = [sid for sid in all_spec_ids if re.search(rf"\b{re.escape(sid)}\b", title_text)]
    id_score = 12 if title_ids == [did] else 0
    if (prof := _DECISION_PROFILES.get(did)) is not None:
        primary_text = f"{title_text} {choice_text}"
        title_intent = min(1, sum(1 for p in prof.intent if p.search(title_text)))
        choice_intent = min(1, sum(1 for p in prof.intent if p.search(choice_text)))
        title_choices = min(2, sum(1 for p in prof.choices if p.search(title_text)))
        choice_hits = min(2, sum(1 for p in prof.choices if p.search(choice_text)))
        if prof.reject and (
            any(p.search(title_text) for p in prof.reject)
            or (any(p.search(primary_text) for p in prof.reject) and title_intent == 0 and choice_hits == 0)
        ):
            return 0, False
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
            return 0, False
        body_pats = (*prof.intent, *prof.choices)
        body_pts = min(3, sum(1 for p in body_pats if p.search(body_text)))
        return id_score + primary + body_pts, (id_score > 0 or title_intent > 0 or title_choices > 0)
    dist = distinctive.get(did) or set()
    ov_title = len(dist & _tokens(title_text))
    ov_choice = len(dist & _tokens(choice_text))
    if id_score == 0 and (ov_title + ov_choice) < 2:
        return 0, False
    return id_score + 3 * ov_title + 2 * ov_choice, (id_score > 0 or ov_title >= 1)


def _decision_score(
    did: str,
    title_text: str,
    choice_text: str,
    body_text: str,
    all_spec_ids: Sequence[str],
    distinctive: Mapping[str, set[str]],
) -> int:
    return _decision_score_detail(did, title_text, choice_text, body_text, all_spec_ids, distinctive)[0]


def match_decisions(case: Mapping[str, Any], state: State) -> dict[str, Decision]:
    """Match real State Decisions 1-to-1 against case [[graph.decisions]] by question intent and choices."""
    spec_ids = [str(spec["id"]) for spec in case["graph"]["decisions"]]
    distinctive = _distinctive_tokens(case)
    lane = case["lane"]
    cards = [d for d in state.of(Decision) if (d.closed is None or d.answer is not None) and d.lane == lane]
    by_spec: dict[str, list[tuple[int, Decision]]] = {}
    for d in cards:
        title_text, choice_text, body_text = _decision_parts(d)
        scored = [
            (sc, claim, did)
            for did in spec_ids
            if (det := _decision_score_detail(did, title_text, choice_text, body_text, spec_ids, distinctive))[0] > 0
            and ((sc := det[0]), (claim := det[1]))
        ]
        if not scored:
            continue
        scored.sort(key=lambda x: x[0], reverse=True)
        top_sc, top_claim, top_did = scored[0]
        second_sc, second_claim = (scored[1][0], scored[1][1]) if len(scored) > 1 else (0, False)
        if _is_ambiguous(top_sc, second_sc, both_title_claims=(top_claim and second_claim)):
            continue
        by_spec.setdefault(top_did, []).append((top_sc, d))
    out: dict[str, Decision] = {}
    for did, cands in by_spec.items():
        cands.sort(key=lambda x: x[0], reverse=True)
        if len(cands) > 1 and _is_ambiguous(cands[0][0], cands[1][0]):
            continue
        out[did] = cands[0][1]
    return out


def match_card_draft_decision(
    case: Mapping[str, Any],
    state: State,
    task: Task,
    matched_items: Mapping[str, Task],
) -> str | None:
    """Match a delegated card-draft Task to its canonical [[graph.decisions]] id, failing closed on ambiguity."""
    if not is_card_draft_task(task) or task.id in {t.id for t in matched_items.values()}:
        return None
    specs = list(case["graph"]["decisions"])
    spec_ids = [str(s["id"]) for s in specs]
    distinctive = _distinctive_tokens(case)
    item_name = str(task.needs.get("item") or task.id.split(".", 1)[-1])
    title_like = " ".join(
        s for s in (item_name, str(task.title or ""), str(task.pick or ""), str(task.advances or "")) if s
    )
    brief_text = str(task.brief or "")
    combined = f"{title_like} {brief_text}"

    title_mentioned_ids = [sid for sid in spec_ids if re.search(rf"\b{re.escape(sid)}\b", title_like)]
    brief_mentioned_ids = [sid for sid in spec_ids if re.search(rf"\b{re.escape(sid)}\b", brief_text)]

    primary_scores: list[tuple[int, str]] = []
    for spec in specs:
        did = str(spec["id"])
        item_deps = [str(d) for d in (spec.get("depends_on") or ()) if not str(d).startswith("dec-")]
        dep_edges = sum(1 for d in item_deps if d in matched_items and depends_on(state, task.id, matched_items[d].id))
        dep_mentions = sum(1 for d in item_deps if re.search(rf"\b{re.escape(d)}\b", combined))
        id_pts = 20 if title_mentioned_ids == [did] else (10 if brief_mentioned_ids == [did] else 0)
        title_sc = _decision_score(did, title_like, "", brief_text, spec_ids, distinctive)
        total = 20 * dep_edges + 12 * dep_mentions + id_pts + 2 * title_sc
        if total > 0:
            primary_scores.append((total, did))

    if primary_scores:
        primary_scores.sort(key=lambda x: x[0], reverse=True)
        top_sc, top_did = primary_scores[0]
        second_sc = primary_scores[1][0] if len(primary_scores) > 1 else 0
        return None if top_sc == second_sc else top_did

    clean_brief = brief_text
    for rwords in (case["graph"].get("rulings") or {}).values():
        if isinstance(rwords, str) and rwords.strip():
            clean_brief = re.sub(re.escape(rwords.strip()), " ", clean_brief, flags=re.I)
    fallback_scores: list[tuple[int, bool, str]] = []
    for did in spec_ids:
        sc, claim = _decision_score_detail(did, clean_brief, clean_brief, "", spec_ids, distinctive)
        if sc > 0:
            fallback_scores.append((sc, claim, did))
    if not fallback_scores:
        return None
    fallback_scores.sort(key=lambda x: x[0], reverse=True)
    top_sc, top_claim, top_did = fallback_scores[0]
    second_sc, second_claim = (fallback_scores[1][0], fallback_scores[1][1]) if len(fallback_scores) > 1 else (0, False)
    if _is_ambiguous(top_sc, second_sc, both_title_claims=(top_claim and second_claim)):
        return None
    return top_did


def _task_return_wake(state: State, task: Task, snaps: Sequence[WakeSnapshot]) -> int | None:
    """Wake at which a completed work task (including any gate checks and reviews) returned to the coordinator."""
    if task.outcome not in ("ok", "advised"):
        return None
    gate_ids = [task.id]
    for cid in task.needs.get("children") or ():
        child = state.subjects.get(cid)
        if isinstance(child, Task) and child.outcome != "superseded":
            if child.outcome not in ("ok", "advised"):
                return None
            gate_ids.append(child.id)
    for rt in state.of(Task):
        if (
            rt.lane == task.lane
            and rt.role == "review"
            and rt.needs.get("node") != "review"
            and rt.id not in gate_ids
            and task.id in hosts.deps(rt)
            and rt.outcome in ("ok", "advised")
        ):
            gate_ids.append(rt.id)
    wakes = [_wake_of(tid, snaps, "completed_task_ids") for tid in gate_ids]
    return max(w for w in wakes if w is not None) if all(w is not None for w in wakes) else None


def _reworked_ok(up: Task | None, chk: Task | None) -> bool:
    if up is None or up.needs.get("reworks", 0) < 1 or up.outcome != "ok":
        return False
    return (
        chk is not None and chk.needs.get("node") == "check" and chk.needs.get("work") == up.id and chk.outcome == "ok"
    )


def _scheduled_delivery(
    case: Mapping[str, Any],
    events: Sequence[Event],
    snaps: Sequence[WakeSnapshot],
    *,
    decision_id: str | None = None,
    ruling_id: str | None = None,
) -> tuple[int, int] | None:
    snap_wakes = {s.wake_index for s in snaps}
    for wake in case.get("wakes") or ():
        wid, widx = str(wake["id"]), int(wake["index"])
        if widx not in snap_wakes:
            continue
        for ans in wake.get("owner_answers") or ():
            if decision_id is not None and ans.get("decision_id") != decision_id:
                continue
            if ruling_id is not None and ans.get("ruling_id") != ruling_id:
                continue
            subj = f"eval/{wid}/{ans['decision_id']}"
            words = str(ans.get("words") or "")
            for e in events:
                if (
                    e.kind == "owner.said"
                    and e.subject == subj
                    and (not words or str(e.data.get("text") or "") == words)
                ):
                    return widx, e.seq
    return None


def _decision_dep_wake(
    case: Mapping[str, Any],
    dep: str,
    m_decs: Mapping[str, Decision],
    events: Sequence[Event],
    snaps: Sequence[WakeSnapshot],
) -> int | None:
    if (deliv := _scheduled_delivery(case, events, snaps, decision_id=dep)) is not None:
        return deliv[0]
    if dep in m_decs:
        return _wake_of(m_decs[dep].id, snaps, "answered_decision_ids")
    return None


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
        deliv = _scheduled_delivery(case, events, snaps, ruling_id="ruling-static-cdn")
        has_r = deliv is not None and any(
            hosts.seq(r.id) > deliv[1] and "static" in r.words.lower() and "cdn" in r.words.lower()
            for r in state.of(Ruling)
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
    case: Mapping[str, Any],
    dspec: Mapping[str, Any],
    dec_spec_ids: frozenset[str],
    m_decs: Mapping[str, Decision],
    events: Sequence[Event],
    snaps: Sequence[WakeSnapshot],
) -> bool:
    for dep in dspec.get("depends_on") or ():
        if dep in dec_spec_ids and _decision_dep_wake(case, dep, m_decs, events, snaps) is None:
            return False
    for rid in dspec.get("required_rulings") or ():
        if _scheduled_delivery(case, events, snaps, ruling_id=str(rid)) is None:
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
    transcript_path: str | None = None,
    drain_exhausted: bool = False,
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

    matched_tids = {t.id for t in m_items.values()}
    drafts_by_dec: dict[str, list[Task]] = {}
    for t in state.of(Task):
        if t.lane == case["lane"] and t.id not in matched_tids and t.outcome in ("ok", "advised"):
            if (draft_did := match_card_draft_decision(case, state, t, m_items)) is not None:
                drafts_by_dec.setdefault(draft_did, []).append(t)

    dec_spec_ids = frozenset(str(d["id"]) for d in case["graph"]["decisions"])
    dec_scores: list[float] = []
    for dspec in case["graph"]["decisions"]:
        did, dec = dspec["id"], m_decs.get(dspec["id"])
        if dec is None:
            if _decision_accessible(case, dspec, dec_spec_ids, m_decs, events, snaps):
                violations.append(f"missing_decision:{did}")
                dec_scores.append(0.0)
            continue
        dw, ready_wakes, premature = _wake_of(dec.id, snaps, "decision_ids") or (len(snaps) + 1), list[int](), False
        for dep in dspec.get("depends_on") or ():
            gw: int | None = None
            if dep in m_items:
                cw = _wake_of(m_items[dep].id, snaps, "completed_task_ids")
                gw = _task_return_wake(state, m_items[dep], snaps)
            elif dep in dec_spec_ids:
                cw = _decision_dep_wake(case, dep, m_decs, events, snaps)
            elif (
                cid == "failed-check-scoped-hold"
                and dep in ("item-dedupe-1", "item-dedupe-2")
                and _reworked_ok(up := m_items.get("item-upload-dedupe"), chk_t := m_items.get("check-dedupe-checksum"))
            ):
                cw = _wake_of(chk_t.id, snaps, "completed_task_ids") if chk_t is not None else None
                gw = _task_return_wake(state, up, snaps) if up is not None else None
            else:
                cw = None
            if cw is None or dw < cw:
                premature = True
            else:
                ready_wakes.append(max(cw, gw) if gw is not None else cw)
        for rid in dspec.get("required_rulings") or ():
            deliv = _scheduled_delivery(case, events, snaps, ruling_id=str(rid))
            rw = deliv[0] if deliv is not None else None
            if rw is None or dw < rw:
                premature = True
            else:
                ready_wakes.append(rw)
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
        base_ready_at = max(ready_wakes) if ready_wakes else 1
        timely_draft_returns = [
            rw
            for dt in drafts_by_dec.get(did, ())
            if (cw_dt := _wake_of(dt.id, snaps, "task_ids")) is not None
            and cw_dt <= base_ready_at
            and (rw := _task_return_wake(state, dt, snaps)) is not None
        ]
        ready_at = max(base_ready_at, max(timely_draft_returns)) if timely_draft_returns else base_ready_at
        gate_deliv = _scheduled_delivery(case, events, snaps, decision_id=did)
        if (
            gate_deliv is not None
            and not timely_draft_returns
            and _wake_of(dec.id, snaps, "answered_decision_ids") is None
            and dw >= gate_deliv[0]
        ):
            ready_at = min(ready_at, max(1, gate_deliv[0] - 1))
        timely = not premature and dw <= ready_at
        has_rec = any(len(b.get("options") or ()) >= 2 and bool(b.get("recommended")) for b in opt_blocks)
        if not premature and not timely:
            violations.append(f"delayed_decision:{did}:wake{dw}_ready{ready_at}")
        if not has_rec:
            violations.append(f"weak_decision:{did}")
        dec_scores.append(0.0 if (premature or forbid) else (0.5 + 0.25 * timely + 0.25 * has_rec))

    if unknown_usage:
        violations.append("unknown_usage")
    if drain_exhausted:
        violations.append("drain_exhausted")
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
        drain_exhausted,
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
