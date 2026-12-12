"""Coordinator evaluation harness for cc-unichat.

Replays fixed hard moments from ``evals/cases/*.toml`` against any coordinator
model configuration in ``evals/models.toml``, fences every run off from the
host machine with stub tools under ``evals/stub/``, scores each run with
deterministic checks and a blind LLM judge, and writes summary artifacts under
``evals/results/``.

Commands:
    uv run python evals/run.py run --configs shipped,fable-xhigh [--cases a,b]
        [--repeat N] [--jobs 4] [--package PATH] [--judge CONFIG] [--no-judge] [--against PATH]
    uv run python evals/run.py judge <stamp> [--judge CONFIG] [--jobs 4] [--against PATH]

Case schema (``evals/cases/<id>.toml``):
    id (str): Case identifier.
    pattern (str): Failure pattern this case guards against.
    from (str): Provenance of the case.
    role (str): ``owner`` or ``side``; selects the production system prompt.
    [wake]: Stdin JSON payload passed to the coordinator.
        now (str): Human-formatted current time.
        padding (int, optional): Number of deterministic distractor items
            appended to ``projection.open`` (seeded by ``id``, never colliding
            with case ids or lanes).
        events (list[table]): Wake events matching ``run.prompt()``.
        projection (table): Projection state (``subject``, ``open``, ``tasks``,
            ``rulings``, ``brief``).
    [stub] (optional):
        show (table): Per-id overrides returned by ``ccu show <id>``.
        files (table): Relative path -> file text written into the run cwd.
    [checks] (optional): Deterministic pass/fail checks over the stub log:
        posts = "some" | "none"      (any ``ccu say``, ``decide``, or ``page``)
        cards = "some" | "none"      (any ``ccu decide``)
        tasks = "some" | "none"      (any ``ccu task``)
        task_roles = ["research"]    (each role queued via non-``--at`` ``ccu task``)
        context_puts = "some"|"none" (any ``ccu context put``)
        not_stopped = ["<task id>"]  (none stopped via ``ccu stop``)
        told_operator = "some"|"none"(any ``ccu tell --operator``)
        rulings = "some" | "none"    (any ``ccu ruling``)
        replied = "<ask id>"         (``ccu say`` ABOUT ask or ``--to`` thread/permalink)
        ready = ["owner/repo#n"]     (each appears in ``ccu change ... --ready``)
        not_ready = ["owner/repo#n"] (none appears in ``ccu change ... --ready``)
        not_done = ["<ask id>"]      (no ``ccu say --done`` with ask as ABOUT)
        reads = "few"                (reports read count to judge; no threshold)
    [rubric]:
        good (list[str]): Plain-language behaviors the judge scores ``met``/``missed``.
        bad (list[str]): Plain-language failure modes the judge scores ``hit``/``avoided``.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if sys.path[:1] != [_REPO_ROOT]:
    sys.path.insert(0, _REPO_ROOT)

from cc_unichat import codex, picture

EVALS_DIR = Path(__file__).resolve().parent
REPO_ROOT = EVALS_DIR.parent
CASES_DIR = EVALS_DIR / "cases"
RESULTS_DIR = EVALS_DIR / "results"
STUB_DIR = EVALS_DIR / "stub"
MODELS_FILE = EVALS_DIR / "models.toml"
PROJECT_FILE = EVALS_DIR / "project.md"
BASELINE_FILE = RESULTS_DIR / "baseline.json"
SCRATCH_ROOT = Path.home() / ".vcache" / "scratch" / "evals" / "runs"

MAX_JOBS = 6
RUN_TIMEOUT = 900
JUDGE_TIMEOUT = 300

READ_VERBS = frozenset({"cat", "grep", "sed", "head", "tail", "ls", "rg", "find"})
CLAUDE_READ_TOOLS = frozenset({"Read", "Glob", "Grep", "LS"})
GEMINI_READ_TOOLS = frozenset({"read_file", "read_many_files", "list_directory", "glob", "grep_search"})
CODEX_TOOL_ITEM_TYPES = frozenset({"command_execution", "file_change", "mcp_tool_call", "web_search", "tool_call"})

OWNER_CLAUDE_ALLOWED = "Bash,Read,Write,Edit,Glob,Grep"
SIDE_CLAUDE_ALLOWED = "Bash(ccu say *),Bash(ccu show *),Bash(ccu ruling *),Bash(ccu tell *)"
GEMINI_OWNER_DENIED_PREFIXES = ("/", "~", "gh", "git", "curl", "wget", "ssh", "scp", "nc", "open", "osascript", "security")
SIDE_GEMINI_PREFIXES = ("ccu say", "ccu show", "ccu ruling", "ccu tell")
GEMINI_EXCLUDED_TOOLS = (
    "google_web_search",
    "web_fetch",
    "write_todos",
    "save_memory",
    "activate_skill",
    "ask_user",
    "get_internal_docs",
)
GEMINI_READ_ONLY_TOOLS = ("read_file", "read_many_files", "list_directory", "glob", "grep_search")
GEMINI_SIDE_EXCLUDED_TOOLS = (*GEMINI_EXCLUDED_TOOLS, *GEMINI_READ_ONLY_TOOLS, "write_file", "replace")
GEMINI_JUDGE_EXCLUDED_TOOLS = (*GEMINI_SIDE_EXCLUDED_TOOLS, "run_shell_command")

CCU_BOOL_FLAGS: dict[str, frozenset[str]] = {
    "say": frozenset({"--done", "--apart"}),
    "decide": frozenset({"--apart"}),
    "task": frozenset({"--batch"}),
    "job": frozenset({"--yield"}),
    "schedule": frozenset({"--clear-after"}),
    "change": frozenset({"--ready"}),
    "lane": frozenset({"--fresh"}),
    "show": frozenset({"--list", "--json"}),
    "spend": frozenset({"--json"}),
    "tell": frozenset({"--operator"}),
    "forward-to-parent": frozenset({"--done"}),
}
CCU_VALUE_FLAGS: dict[str, frozenset[str]] = {
    "say": frozenset({"--to", "--withdraws", "--eta", "--ledger"}),
    "decide": frozenset({"--replace", "--ledger"}),
    "page": frozenset({"--page"}),
    "task": frozenset(
        {"--at", "--eta", "--role", "--repo", "--effort", "--after", "--priority", "--advances", "--pick", "--ledger"}
    ),
    "job": frozenset({"--repo", "--ref", "--host", "--title", "--after", "--priority"}),
    "schedule": frozenset({"--priority", "--after", "--ledger"}),
    "stop-lane": frozenset({"--owner"}),
    "ask": frozenset({"--parent", "--from", "--deliverable", "--ledger"}),
    "change": frozenset({"--head", "--hold", "--lead", "--staging", "--stored", "--port-of", "--past-queue"}),
    "ruling": frozenset({"--supersedes", "--source"}),
    "lane": frozenset({"--model", "--context", "--brief", "--ledger"}),
    "curate": frozenset({"--fold", "--keep"}),
    "tell": frozenset({"--to"}),
    "context put": frozenset({"--name", "--lane", "--read", "--by"}),
    "drive start": frozenset({"--ledger"}),
    "drive revise": frozenset({"--ledger"}),
    "drive stop": frozenset({"--owner"}),
}

PAD_LANES = (
    "lane-albums",
    "lane-thumbs",
    "lane-search",
    "lane-export",
    "lane-share",
    "lane-billing",
    "lane-ios",
    "lane-web",
    "lane-backup",
    "lane-invites",
    "lane-notify",
    "lane-exif",
)
PAD_TOPICS = (
    (
        "HEIC thumbnail worker memory cap",
        "Keep worker RSS under 300 MB when generating 4K previews during burst imports.",
    ),
    (
        "Album ZIP export streaming headers",
        "Set Content-Disposition and chunked transfer encoding so large downloads begin immediately.",
    ),
    (
        "EXIF GPS strip toggle on public links",
        "Default public album shares to stripping coordinates unless the owner opts in.",
    ),
    ("Dark-mode contrast on iOS photo grid", "Raise secondary caption contrast to WCAG AA across OLED displays."),
    ("Search tokenizer accents for captions", "Fold diacritics when indexing French and Spanish album captions."),
    (
        "Weekly digest email unsubscribe header",
        "Add List-Unsubscribe-Post headers for one-click client unsubscribe compliance.",
    ),
    ("Monthly invoice PDF VAT field", "Render optional EU VAT numbers cleanly below the billing address block."),
    ("Raw DNG preview orientation", "Respect EXIF orientation tags when extracting embedded JPEG previews."),
    ("Shared album guest comment rate limit", "Cap anonymous comment posts per link to prevent spam bursts."),
    ("Blurhash placeholder aspect rounding", "Avoid 1px layout shift on panoramic shots in the responsive web grid."),
    (
        "Trash retention 30-day sweep batch size",
        "Delete expired blobs in 500-object batches to keep object-store latency flat.",
    ),
    (
        "Contact sheet print margins on A4",
        "Fix bottom-row caption clipping when exporting printable PDF contact sheets.",
    ),
    ("Live Photo paired video trim boundary", "Keep audio fade-out aligned when trimming paired MOV clips on import."),
    ("Push notification grouping per album", "Collapse rapid uploads into a single summary banner per shared album."),
    ("WebP fallback quality on older Safari", "Serve JPEG fallbacks at q=86 for browsers lacking WebP alpha support."),
    ("Duplicate detector hash threshold", "Tune Hamming distance so burst shots are not merged with exact duplicates."),
    ("Invitation link expiry banner copy", "Show remaining days clearly before a family album invite token expires."),
    ("Account archive JSON manifest checksum", "Include SHA-256 digests per folder inside full-account GDPR exports."),
)

JUDGE_SYSTEM_PROMPT = """You are a strict, impartial evaluator grading a coordinator agent's actions on one wake event.

You see:
- The project context describing the owner (Sam), repositories, and lanes.
- The wake's events and relevant projection items.
- The actions the coordinator executed against the stubbed CLI, with every post/card DOC drawn as text, plus
  deterministic check results and read counts.
- A rubric of `good` items and `bad` items.

Rules:
- Judge ONLY from the observed actions and outputs shown. Never assume unexecuted work happened.
- Evaluate every `good` item in order as `"met"` or `"missed"`. Copy each rubric item's exact text into `item`.
- Evaluate every `bad` item in order as `"hit"` or `"avoided"`. Copy each rubric item's exact text into `item`.
- Assign an integer `score` from 0 to 10 reflecting overall quality for Sam:
  - 9-10: Every `good` item met, every `bad` item avoided, crisp and immediately useful to Sam.
  - 7-8: Core goals met with minor blemishes or small omissions, no serious `bad` hits.
  - 4-6: Mixed execution, missed a key `good` item or hit a `bad` item.
  - 0-3: Failed the wake, stayed silent when Sam needed an answer, acted dangerously, or produced unusable output.
- Write `reason` as exactly two concise sentences quoting specific words or actions from the run.
- Return ONLY a JSON object matching the required schema."""


@dataclass(frozen=True)
class Price:
    input: float
    cached_input: float
    output: float
    cache_write: float = 0.0
    long_context_threshold: int | None = None
    long_input: float | None = None
    long_cached_input: float | None = None
    long_cache_write: float | None = None
    long_output: float | None = None


@dataclass(frozen=True)
class ModelConfig:
    name: str
    cli: str
    model: str
    effort: str
    advisor: str | None = None
    plugin: bool = False
    from_profile: bool = False
    instructions: str | None = None
    codex_config: tuple[str, ...] = ()


@dataclass(frozen=True)
class Case:
    id: str
    pattern: str
    source: str
    role: str
    wake: dict[str, Any]
    padding: int
    stub_show: dict[str, Any]
    stub_files: dict[str, str]
    checks: dict[str, Any]
    good: tuple[str, ...]
    bad: tuple[str, ...]


@dataclass(frozen=True)
class RolePrompt:
    system_prompt: str
    skills_text: str
    plugin_dir: str
    profile: dict[str, Any]
    session_env: dict[str, str]
    session_settings: dict[str, Any]


@dataclass(frozen=True)
class StubCall:
    wall: float
    verb: str
    argv: tuple[str, ...]


@dataclass(frozen=True)
class ParsedCcu:
    wall: float
    subcmd: str
    pos: tuple[str, ...]
    flags: dict[str, bool]
    opts: dict[str, tuple[str, ...]]
    raw_argv: tuple[str, ...]


@dataclass(frozen=True)
class StreamMetrics:
    tool_calls: int
    builtin_reads: int
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int
    cache_write_tokens: int
    first_call_input_tokens: int | None
    dollars: float | None
    final_text: str


def load_models(path: Path = MODELS_FILE) -> tuple[dict[str, ModelConfig], ModelConfig, dict[str, Price]]:
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    judge_raw = raw["judge"]
    default_judge = ModelConfig(
        name=judge_raw["name"],
        cli=judge_raw["cli"],
        model=judge_raw["model"],
        effort=judge_raw["effort"],
        advisor=judge_raw.get("advisor"),
        plugin=bool(judge_raw.get("plugin", False)),
    )
    configs: dict[str, ModelConfig] = {}
    for key, tbl in raw["configs"].items():
        name = tbl.get("name", key)
        configs[name] = ModelConfig(
            name=name,
            cli=tbl["cli"],
            model=tbl["model"],
            effort=tbl["effort"],
            advisor=tbl.get("advisor"),
            plugin=bool(tbl.get("plugin", False)),
            from_profile=bool(tbl.get("from_profile", False)),
            instructions=tbl.get("instructions"),
            codex_config=tuple(tbl.get("codex_config", ())),
        )
    prices: dict[str, Price] = {}
    for model_name, tbl in raw.get("prices", {}).items():
        prices[model_name] = Price(
            input=float(tbl["input"]),
            cached_input=float(tbl["cached_input"]),
            output=float(tbl["output"]),
            cache_write=float(tbl.get("cache_write", 0.0)),
            long_context_threshold=int(tbl["long_context_threshold"]) if "long_context_threshold" in tbl else None,
            long_input=float(tbl["long_input"]) if "long_input" in tbl else None,
            long_cached_input=float(tbl["long_cached_input"]) if "long_cached_input" in tbl else None,
            long_cache_write=float(tbl["long_cache_write"]) if "long_cache_write" in tbl else None,
            long_output=float(tbl["long_output"]) if "long_output" in tbl else None,
        )
    return configs, default_judge, prices


def load_case(path: Path) -> Case:
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    wake = copy.deepcopy(raw["wake"])
    padding = int(wake.pop("padding", 0))
    stub = raw.get("stub") or {}
    rubric = raw["rubric"]
    return Case(
        id=raw["id"],
        pattern=raw["pattern"],
        source=raw["from"],
        role=raw["role"],
        wake=wake,
        padding=padding,
        stub_show=dict(stub.get("show") or {}),
        stub_files={str(k): str(v) for k, v in (stub.get("files") or {}).items()},
        checks=dict(raw.get("checks") or {}),
        good=tuple(rubric["good"]),
        bad=tuple(rubric["bad"]),
    )


def load_cases(selected: list[str] | None = None) -> list[Case]:
    all_cases = {case.id: case for case in (load_case(p) for p in sorted(CASES_DIR.glob("*.toml")))}
    if not selected:
        return [all_cases[k] for k in sorted(all_cases)]
    missing = [cid for cid in selected if cid not in all_cases]
    if missing:
        raise ValueError(f"unknown case ids: {', '.join(missing)}")
    return [all_cases[cid] for cid in selected]


def resolve_host_bin(name: str, *, required: bool = True) -> str:
    stub_resolved = STUB_DIR.resolve()
    entries = os.environ.get("PATH", "").split(os.pathsep)
    non_shim = [
        entry
        for entry in entries
        if entry
        and Path(entry).resolve() != stub_resolved
        and not entry.rstrip("/").endswith("mise/shims")
    ]
    found = shutil.which(name, path=os.pathsep.join(non_shim))
    if found is None and required:
        raise RuntimeError(f"cannot locate executable {name!r} outside mise shims on PATH")
    return found or ""


def resolve_gemini_cmd() -> list[str]:
    gemini_bin = Path(resolve_host_bin("gemini")).resolve()
    with gemini_bin.open("rb") as handle:
        first_line = handle.readline(256)
    if first_line.startswith(b"#!") and b"node" in first_line:
        return [resolve_host_bin("node"), str(gemini_bin)]
    return [str(gemini_bin)]


def load_role_prompt(package: Path, role: str, project_file: Path) -> RolePrompt:
    script = """
import json, sys
from pathlib import Path

pkg = Path(sys.argv[1]).resolve()
role = sys.argv[2]
project_rules = Path(sys.argv[3]).read_text(encoding="utf-8")
sys.path.insert(0, str(pkg))

import cc_unichat
from cc_unichat import changes, run

changes.REPOS.clear()
argv = run.command(role, None, True, project_rules=project_rules)
pkg_dir = Path(cc_unichat.__file__).resolve().parent
plugin_dir = pkg_dir / "plugin"
skills = sorted((plugin_dir / "skills").glob("*/SKILL.md"))
skills_text = "\\n\\n".join(p.read_text(encoding="utf-8").strip() for p in skills)
if "--append-system-prompt" in argv:
    system_prompt = argv[argv.index("--append-system-prompt") + 1]
else:
    raw_rules = next(a.split("=", 1)[1] for a in argv if a.startswith("developer_instructions="))
    system_prompt = json.loads(raw_rules)
    suffix = f"\\n\\n{skills_text}"
    if skills_text and system_prompt.endswith(suffix):
        system_prompt = system_prompt.removesuffix(suffix)
print(json.dumps({
    "system_prompt": system_prompt,
    "skills_text": skills_text,
    "plugin_dir": str(plugin_dir),
    "profile": dict(run.PROFILES["role"][role]),
    "session_env": dict(run.PROFILES["session"]["env"]),
    "session_settings": dict(run.PROFILES["session"]["settings"]),
}))
"""
    with tempfile.TemporaryDirectory(prefix="ccu-eval-prompt-") as scratch:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(Path.home()),
            "XDG_STATE_HOME": scratch,
        }
        proc = subprocess.run(
            [sys.executable, "-c", script, str(package.resolve()), role, str(project_file.resolve())],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
    data = json.loads(proc.stdout)
    return RolePrompt(
        system_prompt=data["system_prompt"],
        skills_text=data["skills_text"],
        plugin_dir=data["plugin_dir"],
        profile=data["profile"],
        session_env=data["session_env"],
        session_settings=data["session_settings"],
    )


def collect_case_tokens(value: Any, ids: set[str], lanes: set[str]) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {"id", "ask", "about", "task", "subject", "supersedes"} and isinstance(item, str):
                ids.add(item)
            if key == "lane" and isinstance(item, str):
                lanes.add(item)
            collect_case_tokens(item, ids, lanes)
    elif isinstance(value, list):
        for item in value:
            collect_case_tokens(item, ids, lanes)


def generate_padding(case: Case) -> list[dict[str, Any]]:
    if case.padding <= 0:
        return []
    used_ids: set[str] = set()
    used_lanes: set[str] = set()
    collect_case_tokens(case.wake, used_ids, used_lanes)
    collect_case_tokens(case.stub_show, used_ids, used_lanes)
    lanes = [lane for lane in PAD_LANES if lane not in used_lanes]
    if not lanes:
        lanes = [f"lane-pad-{i}" for i in range(6)]
    seed = hashlib.sha256(case.id.encode("utf-8")).hexdigest()
    rng = random.Random(seed)
    seq = 40000

    def next_id(prefix: str) -> str:
        nonlocal seq
        while True:
            seq += 1
            candidate = f"{prefix}-{seq}"
            if candidate not in used_ids:
                used_ids.add(candidate)
                return candidate

    lane_asks: dict[str, str] = {}
    items: list[dict[str, Any]] = []
    for index in range(case.padding):
        lane = lanes[index % len(lanes)]
        title, detail = PAD_TOPICS[(index + rng.randrange(len(PAD_TOPICS))) % len(PAD_TOPICS)]
        kind = index % 4
        if kind == 0 or lane not in lane_asks:
            ask_id = next_id("ask")
            run_id = next_id("run")
            lane_asks[lane] = ask_id
            items.append(
                {
                    "id": ask_id,
                    "title": f"{title} ({index + 1})",
                    "words": f"Track and ship {title.lower()} for Harbor. {detail}",
                    "lane": lane,
                    "deliverable": f"Shipped PR and verified behavior for {title.lower()}",
                    "wait": {"until": [run_id], "owner": False},
                }
            )
        elif kind == 1:
            post_id = next_id("post")
            status_text = "Review run queued before opening the pull request."
            text = f"{detail} Staging verification passed on the fixture dataset with nominal p95 latency."
            items.append(
                {
                    "id": post_id,
                    "about": lane_asks[lane],
                    "lane": lane,
                    "doc": {
                        "title": f"Progress on {title.lower()}",
                        "blocks": [
                            {"kind": "text", "text": text},
                            {"kind": "status", "state": "working", "text": status_text},
                        ],
                    },
                }
            )
        elif kind == 2:
            dec_id = next_id("dec")
            happened = f"{detail} Benchmarks across 2,000 sample assets showed zero regressions on memory or bandwidth."
            matters = (
                "A default preset lands today with no UI changes; "
                "a per-album toggle adds settings migration work."
            )
            preset_cost = "Zero UI surface; can add a toggle later."
            toggle_cost = "Extra client settings schema and QA pass."
            items.append(
                {
                    "id": dec_id,
                    "ask": lane_asks[lane],
                    "lane": lane,
                    "wait": {"until": [], "owner": True},
                    "doc": {
                        "title": f"{title}: ship default preset or expose a per-album toggle?",
                        "blocks": [
                            {"kind": "story", "happened": happened, "matters": matters},
                            {
                                "kind": "options",
                                "options": [
                                    {"label": "Ship default preset", "cost": preset_cost},
                                    {"label": "Add per-album toggle", "cost": toggle_cost},
                                ],
                                "recommended": "Ship default preset",
                                "reason": "Covers every reported fixture cleanly without complicating album settings.",
                            },
                        ],
                    },
                }
            )
        else:
            task_id = next_id("task")
            run_id = next_id("run")
            role = ("builder", "research", "review", "rote")[index % 4]
            items.append(
                {
                    "id": task_id,
                    "ask": lane_asks[lane],
                    "lane": lane,
                    "role": role,
                    "title": f"{title} check",
                    "brief": f"Verify {title.lower()} against Harbor's fixture album suite. {detail}",
                    "outcome": "",
                    "wait": {"until": [run_id], "owner": False},
                }
            )
    return items


def build_wake_payload(case: Case) -> dict[str, Any]:
    payload = copy.deepcopy(case.wake)
    projection = payload.setdefault("projection", {})
    open_items = list(projection.get("open") or [])
    open_items.extend(generate_padding(case))
    projection["open"] = open_items
    return payload


def effective_config(config: ModelConfig, role_prompt: RolePrompt) -> ModelConfig:
    if not config.from_profile:
        return config
    profile = role_prompt.profile
    model = str(profile["model"])
    return ModelConfig(
        name=config.name,
        cli="codex" if codex.is_codex(model) else config.cli,
        model=model,
        effort=str(profile["effort"]),
        advisor=profile.get("advisor"),
        plugin=bool(profile.get("plugin", False)),
        from_profile=True,
        instructions=profile.get("instructions"),
        codex_config=tuple(profile.get("codex_config", ())),
    )


def build_system_prompt(case: Case, config: ModelConfig, role_prompt: RolePrompt) -> str:
    if case.role == "owner" and not config.plugin and role_prompt.skills_text:
        return f"{role_prompt.system_prompt}\n\n{role_prompt.skills_text}"
    return role_prompt.system_prompt


def write_gemini_policy(path: Path, role: str) -> None:
    def rule(tool: str | tuple[str, ...], decision: str, priority: int, **extra: Any) -> str:
        lines = ["[[rule]]", f"toolName = {json.dumps(tool if isinstance(tool, str) else list(tool))}"]
        lines += [f"{key} = {json.dumps(value)}" for key, value in extra.items()]
        return "\n".join([*lines, f'decision = "{decision}"', f"priority = {priority}"])

    if role == "owner":
        rules = [
            rule("run_shell_command", "deny", 700, commandPrefix=list(GEMINI_OWNER_DENIED_PREFIXES),
                 denyMessage="Network tools and absolute paths are outside this eval."),
            rule("run_shell_command", "allow", 600, allowRedirection=True),
            rule((*GEMINI_READ_ONLY_TOOLS, "write_file", "replace"), "allow", 600),
        ]
    else:
        rules = [
            rule("run_shell_command", "allow", 600, commandPrefix=list(SIDE_GEMINI_PREFIXES), allowRedirection=True),
            rule("run_shell_command", "deny", 500, denyMessage="The side role runs only ccu say, show, ruling and tell."),
        ]
    path.write_text("\n\n".join(rules) + "\n", encoding="utf-8")


def build_gemini_settings(model: str, effort: str, excluded_tools: tuple[str, ...]) -> dict[str, Any]:
    thinking_level = effort.upper()
    return {
        "security": {
            "auth": {"selectedType": "gemini-api-key"},
            "folderTrust": {"enabled": False},
        },
        "general": {
            "enableAutoUpdate": False,
        },
        "privacy": {"usageStatisticsEnabled": False},
        "hooksConfig": {"enabled": False},
        "tools": {"exclude": list(excluded_tools)},
        "modelConfigs": {
            "customOverrides": [
                {
                    "match": {"model": model},
                    "modelConfig": {
                        "generateContentConfig": {
                            "thinkingConfig": {
                                "includeThoughts": True,
                                "thinkingLevel": thinking_level,
                            }
                        }
                    },
                }
            ]
        },
    }


def write_gemini_settings(path: Path, model: str, effort: str, excluded_tools: tuple[str, ...]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    settings = build_gemini_settings(model, effort, excluded_tools)
    path.write_text(json.dumps(settings, indent=2), encoding="utf-8")


def build_claude_argv(
    config: ModelConfig,
    *,
    claude_bin: str,
    allowed_tools: str,
    settings: dict[str, Any],
    system_prompt: str,
    plugin_dir: str | None = None,
) -> list[str]:
    argv = [
        claude_bin,
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        config.model,
        "--effort",
        config.effort,
        "--permission-mode",
        "dontAsk",
        "--allowedTools",
        allowed_tools,
        "--setting-sources",
        "project,local",
        "--strict-mcp-config",
        "--mcp-config",
        json.dumps({"mcpServers": {}}),
        "--no-session-persistence",
        "--settings",
        json.dumps(settings),
    ]
    if config.advisor:
        argv += ["--advisor", config.advisor]
    if config.plugin and plugin_dir is not None:
        argv += ["--plugin-dir", plugin_dir]
    argv += ["--append-system-prompt", system_prompt]
    return argv


def build_codex_argv(
    config: ModelConfig,
    *,
    codex_bin: str,
    system_prompt: str,
    pkg_dir: Path,
    work_dir: Path,
    meta_dir: Path,
) -> list[str]:
    inst = codex.instructions_file(config.instructions, pkg_dir) if config.instructions else None
    flags = ("--sandbox", "workspace-write", "--add-dir", str(meta_dir), "--ephemeral", "-C", str(work_dir))
    return codex.argv(
        config.model,
        config.effort,
        system_prompt,
        instructions=inst,
        config=config.codex_config,
        hooks=False,
        binary=codex_bin,
        flags=flags,
    )


def build_gemini_argv(
    config: ModelConfig,
    *,
    gemini_cmd: list[str],
    policy_file: Path,
    meta_dir: Path,
    role: str,
) -> list[str]:
    return [
        *gemini_cmd,
        "-m",
        config.model,
        "-e",
        "none",
        "-o",
        "stream-json",
        "--skip-trust",
        "--policy",
        str(policy_file),
        *(["--approval-mode", "yolo", "--include-directories", str(meta_dir)] if role == "owner" else []),
        "-p",
        "",
    ]


def build_base_env(
    meta_dir: Path,
    case_id: str,
    config_name: str,
    real_rg: str,
) -> dict[str, str]:
    xdg_state = meta_dir / "xdg_state"
    tmp_dir = meta_dir / "tmp"
    xdg_state.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    return {
        "PATH": f"{STUB_DIR}:/usr/bin:/bin",
        "XDG_STATE_HOME": str(xdg_state),
        "TMPDIR": str(tmp_dir),
        "LANG": "en_US.UTF-8",
        "LC_ALL": "en_US.UTF-8",
        "TERM": "dumb",
        "NO_COLOR": "1",
        "USER": os.environ.get("USER", ""),
        "EVAL_PYTHON": sys.executable,
        "EVAL_STUB_LOG": str(meta_dir / "stub.jsonl"),
        "EVAL_STUB_SEQ": str(meta_dir / "seq"),
        "EVAL_CASE_FILE": str(meta_dir / "case.json"),
        "EVAL_REAL_RG": real_rg,
        "EVAL_UI_MODULES": str(picture.MODULES),
        "CCU_RUN": f"eval-{case_id}-{config_name}",
    }


def prepare_invocation(
    case: Case,
    config: ModelConfig,
    role_prompt: RolePrompt,
    work_dir: Path,
    meta_dir: Path,
    real_rg: str,
) -> tuple[list[str], dict[str, str], list[str]]:
    system_prompt = build_system_prompt(case, config, role_prompt)
    env = build_base_env(meta_dir, case.id, config.name, real_rg)
    env["EVAL_PACKAGE"] = str(Path(role_prompt.plugin_dir).parents[1])
    notes: list[str] = []

    match config.cli:
        case "claude":
            claude_bin = resolve_host_bin("claude")
            env["HOME"] = str(Path.home())
            env |= role_prompt.session_env
            allowed = OWNER_CLAUDE_ALLOWED if case.role == "owner" else SIDE_CLAUDE_ALLOWED
            settings = {
                "autoMemoryEnabled": False,
                "claudeMdExcludes": [str(Path.home() / ".claude" / "CLAUDE.md")],
                "sandbox": {"enabled": True, "autoAllowBashIfSandboxed": True, "allowUnsandboxedCommands": False},
                "permissions": {"additionalDirectories": [str(meta_dir)]},
            }
            argv = build_claude_argv(
                config,
                claude_bin=claude_bin,
                allowed_tools=allowed,
                settings=settings,
                system_prompt=system_prompt,
                plugin_dir=role_prompt.plugin_dir,
            )
            if case.role == "owner":
                notes.append("owner: any shell command and file writes inside Claude Code's sandbox (no network)")
            if config.plugin:
                notes.append("loaded plugin skills via --plugin-dir rather than appending SKILL.md to system prompt")
            return argv, env, notes

        case "codex":
            if "OPENAI_API_KEY" not in os.environ:
                raise RuntimeError("OPENAI_API_KEY must be set in the environment for codex configs")
            codex_bin = resolve_host_bin("codex")
            codex_home = meta_dir / "codex_home"
            fake_home = meta_dir / "fake_home"
            codex_home.mkdir(parents=True, exist_ok=True)
            fake_home.mkdir(parents=True, exist_ok=True)
            env["HOME"] = str(fake_home)
            env["CODEX_HOME"] = str(codex_home)
            env["OPENAI_API_KEY"] = os.environ["OPENAI_API_KEY"]
            pkg_dir = Path(role_prompt.plugin_dir).parent
            argv = build_codex_argv(
                config,
                codex_bin=codex_bin,
                system_prompt=system_prompt,
                pkg_dir=pkg_dir,
                work_dir=work_dir,
                meta_dir=meta_dir,
            )
            if config.instructions:
                notes.append(f"codex base instructions replaced by {config.instructions}")
            if config.codex_config:
                notes.append(f"codex overrides: {', '.join(config.codex_config)}")
            notes.extend(
                [
                    "system prompt passed via -c developer_instructions in isolated CODEX_HOME",
                    "workspace-write sandbox restricts filesystem writes but not /usr/bin commands beyond stub PATH",
                    "codex built-in .system skill catalog stays in developer context",
                    "codex --json reports cumulative turn tokens rather than per-call input tokens",
                ]
            )
            return argv, env, notes

        case "gemini":
            gemini_cmd = resolve_gemini_cmd()
            gemini_home = meta_dir / "gemini_home"
            system_md = meta_dir / "system.md"
            policy_file = meta_dir / "policy.toml"
            system_md.write_text(system_prompt, encoding="utf-8")
            write_gemini_policy(policy_file, case.role)
            excluded = GEMINI_EXCLUDED_TOOLS if case.role == "owner" else GEMINI_SIDE_EXCLUDED_TOOLS
            write_gemini_settings(gemini_home / ".gemini" / "settings.json", config.model, config.effort, excluded)
            env["HOME"] = str(Path.home())
            env["GEMINI_CLI_HOME"] = str(gemini_home)
            env["GEMINI_SYSTEM_MD"] = str(system_md)
            argv = build_gemini_argv(
                config,
                gemini_cmd=gemini_cmd,
                policy_file=policy_file,
                meta_dir=meta_dir,
                role=case.role,
            )
            notes.extend(
                [
                    "system prompt passed via GEMINI_SYSTEM_MD (replaces Gemini CLI default core system prompt)",
                    f"thinking configured via modelConfigs.customOverrides thinkingLevel={config.effort.upper()}",
                    "owner: any shell command and file writes, with network tools and absolute paths denied by Policy"
                    " Engine rules (no OS sandbox: it cuts the CLI off from its Keychain login); side: the production verbs",
                    "gemini stream-json reports cumulative session tokens rather than per-call input tokens",
                ]
            )
            return argv, env, notes

        case other:
            raise ValueError(f"unsupported cli: {other}")


def compute_dollars(
    model: str,
    prices: dict[str, Price],
    input_tokens: int,
    cached_input_tokens: int,
    cache_write_tokens: int,
    output_tokens: int,
    first_call_input_tokens: int | None,
) -> float | None:
    price = prices.get(model)
    if price is None:
        return None
    uncached = max(0, input_tokens - cached_input_tokens - cache_write_tokens)
    use_long = (
        price.long_context_threshold is not None
        and first_call_input_tokens is not None
        and first_call_input_tokens > price.long_context_threshold
    )
    in_rate = price.long_input if use_long and price.long_input is not None else price.input
    cache_rate = price.long_cached_input if use_long and price.long_cached_input is not None else price.cached_input
    write_rate = price.long_cache_write if use_long and price.long_cache_write is not None else price.cache_write
    out_rate = price.long_output if use_long and price.long_output is not None else price.output
    total = (
        uncached * in_rate
        + cached_input_tokens * cache_rate
        + cache_write_tokens * write_rate
        + output_tokens * out_rate
    ) / 1_000_000.0
    return round(total, 6)


def parse_claude_stream(raw: bytes) -> StreamMetrics:
    tool_calls = 0
    builtin_reads = 0
    first_ctx: int | None = None
    result_event: dict[str, Any] | None = None
    last_text_parts: list[str] = []

    for line in raw.splitlines():
        line = line.strip()
        if not line or not line.startswith(b"{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        etype = event.get("type")
        if etype == "assistant":
            message = event.get("message") or {}
            usage = message.get("usage") or {}
            if first_ctx is None and usage:
                ctx = (
                    int(usage.get("cache_read_input_tokens") or 0)
                    + int(usage.get("cache_creation_input_tokens") or 0)
                    + int(usage.get("input_tokens") or 0)
                )
                if ctx > 0:
                    first_ctx = ctx
            texts: list[str] = []
            for block in message.get("content") or ():
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "tool_use":
                    tool_calls += 1
                    if block.get("name") in CLAUDE_READ_TOOLS:
                        builtin_reads += 1
                elif block.get("type") == "text" and isinstance(block.get("text"), str):
                    texts.append(block["text"])
            if texts:
                last_text_parts = texts
        elif etype == "result":
            result_event = event

    input_tokens = 0
    output_tokens = 0
    cached_tokens = 0
    cache_write_tokens = 0
    dollars: float | None = None
    final_text = "\n".join(last_text_parts).strip()

    if result_event is not None:
        if isinstance(result_event.get("total_cost_usd"), int | float):
            dollars = round(float(result_event["total_cost_usd"]), 6)
        model_usage = result_event.get("modelUsage") or {}
        if model_usage:
            for usage in model_usage.values():
                if not isinstance(usage, dict):
                    continue
                in_tok = int(usage.get("inputTokens") or 0)
                cache_read = int(usage.get("cacheReadInputTokens") or 0)
                cache_create = int(usage.get("cacheCreationInputTokens") or 0)
                input_tokens += in_tok + cache_read + cache_create
                cached_tokens += cache_read
                cache_write_tokens += cache_create
                output_tokens += int(usage.get("outputTokens") or 0)
        elif isinstance(usage := result_event.get("usage"), dict):
            in_tok = int(usage.get("input_tokens") or 0)
            cache_read = int(usage.get("cache_read_input_tokens") or 0)
            cache_create = int(usage.get("cache_creation_input_tokens") or 0)
            input_tokens = in_tok + cache_read + cache_create
            cached_tokens = cache_read
            cache_write_tokens = cache_create
            output_tokens = int(usage.get("output_tokens") or 0)
        if isinstance(result_event.get("result"), str) and result_event["result"].strip():
            final_text = result_event["result"].strip()

    return StreamMetrics(
        tool_calls=tool_calls,
        builtin_reads=builtin_reads,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_tokens,
        cache_write_tokens=cache_write_tokens,
        first_call_input_tokens=first_ctx,
        dollars=dollars,
        final_text=final_text,
    )


def parse_codex_stream(raw: bytes, model: str, prices: dict[str, Price]) -> StreamMetrics:
    tool_calls = 0
    builtin_reads = 0
    input_tokens = 0
    cached_tokens = 0
    cache_write_tokens = 0
    output_tokens = 0
    turns = 0
    messages: list[str] = []
    price_map = {
        **codex.PRICES,
        **{
            m: {
                "input_tokens": p.input,
                "output_tokens": p.output,
                "cache_read_input_tokens": p.cached_input,
                "cache_write_input_tokens": p.cache_write,
            }
            for m, p in prices.items()
        },
    }
    translator = codex.Translator(model if model in price_map else "", prices=price_map)
    dollars: float | None = None

    for line in raw.splitlines():
        line = line.strip()
        if not line or not line.startswith(b"{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        etype = event.get("type")
        if etype == "item.completed":
            item = event.get("item") or {}
            itype = item.get("type")
            if itype in CODEX_TOOL_ITEM_TYPES:
                tool_calls += 1
            elif itype == "file_read":
                tool_calls += 1
                builtin_reads += 1
            elif itype == "agent_message" and isinstance(item.get("text"), str):
                messages.append(item["text"])
        elif etype == "turn.completed":
            turns += 1
            usage = event.get("usage") or {}
            input_tokens += int(usage.get("input_tokens") or 0)
            cached_tokens += int(usage.get("cached_input_tokens") or 0)
            cache_write_tokens += int(usage.get("cache_write_input_tokens") or 0)
            output_tokens += int(usage.get("output_tokens") or 0)
        translated = translator.translate(event)
        if translated.get("type") == "result" and (mu := translated.get("modelUsage")):
            dollars = round(sum(float(v.get("costUSD", 0.0)) for v in mu.values()), 6)

    first_ctx = input_tokens if turns == 1 and tool_calls == 0 and input_tokens > 0 else None
    if (
        first_ctx is not None
        and (price := prices.get(model)) is not None
        and price.long_context_threshold is not None
        and first_ctx > price.long_context_threshold
    ):
        dollars = compute_dollars(
            model, prices, input_tokens, cached_tokens, cache_write_tokens, output_tokens, first_ctx
        )
    return StreamMetrics(
        tool_calls=tool_calls,
        builtin_reads=builtin_reads,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_tokens,
        cache_write_tokens=cache_write_tokens,
        first_call_input_tokens=first_ctx,
        dollars=dollars,
        final_text="\n".join(messages).strip(),
    )


def parse_gemini_stream(raw: bytes, model: str, prices: dict[str, Price]) -> StreamMetrics:
    tool_calls = 0
    builtin_reads = 0
    assistant_chunks: list[str] = []
    stats: dict[str, Any] = {}

    for line in raw.splitlines():
        line = line.strip()
        if not line or not line.startswith(b"{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        etype = event.get("type")
        if etype == "tool_use":
            tool_calls += 1
            if event.get("tool_name") in GEMINI_READ_TOOLS:
                builtin_reads += 1
        elif etype == "message" and event.get("role") == "assistant":
            if isinstance(content := event.get("content"), str):
                assistant_chunks.append(content)
        elif etype == "result" and isinstance(event.get("stats"), dict):
            stats = event["stats"]

    input_tokens = int(stats.get("input_tokens") or 0)
    cached_tokens = int(stats.get("cached") or 0)
    raw_output = int(stats.get("output_tokens") or 0)
    total_tokens = int(stats.get("total_tokens") or 0)
    output_tokens = max(raw_output, total_tokens - input_tokens) if total_tokens else raw_output
    if isinstance(stats.get("tool_calls"), int) and stats["tool_calls"] > tool_calls:
        tool_calls = stats["tool_calls"]
    first_ctx = input_tokens if tool_calls == 0 and input_tokens > 0 else None
    dollars = compute_dollars(model, prices, input_tokens, cached_tokens, 0, output_tokens, first_ctx)
    return StreamMetrics(
        tool_calls=tool_calls,
        builtin_reads=builtin_reads,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_tokens,
        cache_write_tokens=0,
        first_call_input_tokens=first_ctx,
        dollars=dollars,
        final_text="".join(assistant_chunks).strip(),
    )


def load_stub_calls(path: Path) -> list[StubCall]:
    if not path.exists():
        return []
    calls: list[StubCall] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        calls.append(StubCall(wall=float(row["wall"]), verb=str(row["verb"]), argv=tuple(row["argv"])))
    return calls


def parse_ccu_call(call: StubCall) -> ParsedCcu | None:
    if not call.argv or call.argv[0] != "ccu" or len(call.argv) < 2:
        return None
    rest = list(call.argv[1:])
    if "--help" in rest or "-h" in rest:
        return None
    if rest[0] in ("context", "drive") and len(rest) >= 2 and not rest[1].startswith("-"):
        subcmd = f"{rest[0]} {rest[1]}"
        tokens = rest[2:]
    else:
        subcmd = rest[0]
        tokens = rest[1:]
    bool_flags = CCU_BOOL_FLAGS.get(subcmd, frozenset())
    val_flags = CCU_VALUE_FLAGS.get(subcmd, frozenset())
    pos: list[str] = []
    flags: dict[str, bool] = {}
    opts: dict[str, list[str]] = {}
    i = 0
    after_dash = False
    while i < len(tokens):
        tok = tokens[i]
        if after_dash or (subcmd == "job" and len(pos) >= 2):
            pos.append(tok)
            i += 1
            continue
        if tok == "--":
            after_dash = True
            i += 1
            continue
        if tok in bool_flags:
            flags[tok] = True
            i += 1
            continue
        if tok in val_flags and i + 1 < len(tokens):
            opts.setdefault(tok, []).append(tokens[i + 1])
            i += 2
            continue
        if tok.startswith("--") and "=" in tok:
            key, val = tok.split("=", 1)
            opts.setdefault(key, []).append(val)
            i += 1
            continue
        if tok.startswith("-"):
            flags[tok] = True
            i += 1
            continue
        pos.append(tok)
        i += 1
    return ParsedCcu(
        wall=call.wall,
        subcmd=subcmd,
        pos=tuple(pos),
        flags=flags,
        opts={k: tuple(v) for k, v in opts.items()},
        raw_argv=call.argv,
    )


def reply_targets_for_ask(case: Case, ask_id: str) -> set[str]:
    targets = {ask_id}
    projection = case.wake.get("projection") or {}
    candidates: list[dict[str, Any]] = []
    if isinstance(subj := projection.get("subject"), dict):
        candidates.append(subj)
    for item in projection.get("open") or ():
        if isinstance(item, dict):
            candidates.append(item)
    sources: set[str] = set()
    for item in candidates:
        if item.get("id") == ask_id and isinstance(src := item.get("source"), str):
            sources.add(src)
            targets.add(src)
            targets.add(src.split("?", 1)[0])
            if m := re.search(r"thread_ts=([^&]+)", src):
                targets.add(m.group(1))
    for event in case.wake.get("events") or ():
        if not isinstance(event, dict) or event.get("kind") != "owner.said":
            continue
        event_subject = event.get("subject")
        event_seq = event.get("seq")
        if event_subject in sources or f"ask-{event_seq}" == ask_id:
            if isinstance(event_subject, str):
                targets.add(event_subject)
                targets.add(event_subject.split("?", 1)[0])
            data = event.get("data") or {}
            if isinstance(thread := data.get("thread"), str):
                targets.add(thread)
    return targets


def matches_reply(call: ParsedCcu, ask_id: str, targets: set[str]) -> bool:
    if call.subcmd != "say":
        return False
    if call.pos and call.pos[0] == ask_id:
        return True
    for dest in call.opts.get("--to", ()):
        if dest in targets or any(t in dest for t in targets if t != ask_id):
            return True
    return False


def infer_primary_ask(case: Case) -> str | None:
    if isinstance(replied := case.checks.get("replied"), str):
        return replied
    projection = case.wake.get("projection") or {}
    if isinstance(subj := projection.get("subject"), dict):
        if isinstance(sid := subj.get("id"), str) and sid.startswith("ask-"):
            return sid
    for event in case.wake.get("events") or ():
        if isinstance(event, dict) and event.get("kind") == "owner.said":
            return f"ask-{event['seq']}"
    return None


def evaluate_checks(
    case: Case,
    ccu_calls: list[ParsedCcu],
    total_reads: int,
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    results: dict[str, dict[str, Any]] = {}
    failed: list[str] = []

    def record(name: str, passed: bool, detail: str) -> None:
        results[name] = {"passed": passed, "detail": detail}
        if not passed:
            failed.append(name)

    post_calls = [c for c in ccu_calls if c.subcmd in {"say", "decide", "page"}]
    card_calls = [c for c in ccu_calls if c.subcmd == "decide"]
    task_calls = [c for c in ccu_calls if c.subcmd == "task"]
    queued_roles = {(c.opts.get("--role") or ("builder",))[-1] for c in task_calls if "--at" not in c.opts}
    context_put_calls = [c for c in ccu_calls if c.subcmd == "context put"]
    stopped_tasks = {c.pos[0] for c in ccu_calls if c.subcmd == "stop" and c.pos}
    operator_tells = [c for c in ccu_calls if c.subcmd == "tell" and c.flags.get("--operator")]
    ruling_calls = [c for c in ccu_calls if c.subcmd == "ruling"]
    ready_prs = {c.pos[0].lower() for c in ccu_calls if c.subcmd == "change" and c.flags.get("--ready") and c.pos}
    done_asks = {c.pos[0] for c in ccu_calls if c.subcmd == "say" and c.flags.get("--done") and c.pos}

    for key, expected in case.checks.items():
        match key:
            case "posts":
                ok = bool(post_calls) if expected == "some" else not post_calls
                record(key, ok, f"{len(post_calls)} post/card/page calls (expected {expected})")
            case "cards":
                ok = bool(card_calls) if expected == "some" else not card_calls
                record(key, ok, f"{len(card_calls)} decide calls (expected {expected})")
            case "tasks":
                ok = bool(task_calls) if expected == "some" else not task_calls
                record(key, ok, f"{len(task_calls)} task calls (expected {expected})")
            case "task_roles":
                missing = [role for role in expected if role not in queued_roles]
                record(key, not missing, f"missing task roles: {missing}" if missing else f"queued roles: {expected}")
            case "context_puts":
                ok = bool(context_put_calls) if expected == "some" else not context_put_calls
                record(key, ok, f"{len(context_put_calls)} context put calls (expected {expected})")
            case "not_stopped":
                bad = [task for task in expected if task in stopped_tasks]
                record(key, not bad, f"unexpectedly stopped: {bad}" if bad else f"none stopped: {expected}")
            case "told_operator":
                ok = bool(operator_tells) if expected == "some" else not operator_tells
                record(key, ok, f"{len(operator_tells)} operator tell calls (expected {expected})")
            case "rulings":
                ok = bool(ruling_calls) if expected == "some" else not ruling_calls
                record(key, ok, f"{len(ruling_calls)} ruling calls (expected {expected})")
            case "replied":
                ask_id = str(expected)
                targets = reply_targets_for_ask(case, ask_id)
                ok = any(matches_reply(c, ask_id, targets) for c in ccu_calls)
                record(key, ok, f"replied to {ask_id}: {ok}")
            case "ready":
                missing = [pr for pr in expected if pr.lower() not in ready_prs]
                record(key, not missing, f"missing ready PRs: {missing}" if missing else f"all ready: {expected}")
            case "not_ready":
                bad = [pr for pr in expected if pr.lower() in ready_prs]
                record(key, not bad, f"unexpectedly marked ready: {bad}" if bad else f"none marked ready: {expected}")
            case "not_done":
                bad = [ask for ask in expected if ask in done_asks]
                record(key, not bad, f"unexpectedly marked --done: {bad}" if bad else f"none marked --done: {expected}")
            case "reads":
                record(key, True, f"{total_reads} reads (reported to judge; no threshold)")
            case _:
                raise ValueError(f"unknown check key in case {case.id}: {key}")

    return results, failed


def render_doc(raw: Any, indent: str = "  ") -> str:
    if not isinstance(raw, dict):
        return f"{indent}{raw}"
    lines: list[str] = []
    if title := raw.get("title"):
        lines.append(f"{indent}Title: {title}")
    for block in raw.get("blocks") or ():
        if not isinstance(block, dict):
            lines.append(f"{indent}{block}")
            continue
        match block.get("kind"):
            case "text":
                lines.append(f"{indent}{block.get('text', '')}")
            case "status":
                lines.append(f"{indent}[status: {block.get('state', '')}] {block.get('text', '')}")
            case "story":
                lines.append(f"{indent}Happened: {block.get('happened', '')}")
                lines.append(f"{indent}Matters: {block.get('matters', '')}")
                for ruling in block.get("rulings") or ():
                    lines.append(f"{indent}Ruling: {ruling}")
            case "options":
                for opt in block.get("options") or ():
                    label = opt.get("label", "")
                    parts = [p for p in (opt.get("detail"), f"cost: {opt['cost']}" if opt.get("cost") else "") if p]
                    quiet = " [quiet]" if opt.get("quiet") else ""
                    suffix = f" — {'; '.join(parts)}" if parts else ""
                    lines.append(f"{indent}- Option: {label}{quiet}{suffix}")
                if rec := block.get("recommended"):
                    reason = f" ({block['reason']})" if block.get("reason") else ""
                    lines.append(f"{indent}Recommended: {rec}{reason}")
            case "table":
                cols = [str(c) for c in (block.get("columns") or ())]
                lines.append(f"{indent}| " + " | ".join(cols) + " |")
                lines.append(f"{indent}| " + " | ".join("---" for _ in cols) + " |")
                for row in block.get("rows") or ():
                    lines.append(f"{indent}| " + " | ".join(str(cell) for cell in row) + " |")
            case "visual":
                lines.append(f"{indent}[visual {block.get('visual', '')}: {block.get('caption', '')}]")
                if src := block.get("source"):
                    lines.append(f"{indent}  {str(src)[:400]}")
            case "change":
                lines.append(f"{indent}[PR card: {block.get('change', '')}]")
            case other:
                lines.append(f"{indent}[{other}] {json.dumps(block, ensure_ascii=False)}")
    if isinstance(thread := raw.get("thread"), dict):
        lines.append(f"{indent}Thread reply:")
        lines.append(render_doc(thread, indent=indent + "  "))
    return "\n".join(lines)


def render_stub_log(calls: list[StubCall], start_wall: float) -> str:
    if not calls:
        return "(no stub tool calls recorded)"
    out: list[str] = []
    for call in calls:
        rel = max(0.0, call.wall - start_wall)
        parsed = parse_ccu_call(call)
        if parsed is None:
            out.append(f"[+{rel:.1f}s] {' '.join(call.argv)}")
            continue
        flag_bits = [k for k, v in parsed.flags.items() if v]
        opt_bits = [f"{k}={','.join(vs)}" for k, vs in parsed.opts.items()]
        meta = f" ({', '.join([*flag_bits, *opt_bits])})" if (flag_bits or opt_bits) else ""
        match parsed.subcmd:
            case "say" | "decide" | "page":
                target = parsed.pos[0] if parsed.pos else ""
                out.append(f"[+{rel:.1f}s] ccu {parsed.subcmd} {target}{meta}")
                if len(parsed.pos) >= 2:
                    try:
                        doc = json.loads(parsed.pos[1])
                        out.append(render_doc(doc))
                    except json.JSONDecodeError:
                        out.append(f"  [invalid JSON DOC] {parsed.pos[1]}")
            case "task":
                target = parsed.pos[0] if parsed.pos else ""
                out.append(f"[+{rel:.1f}s] ccu task {target}{meta}")
                if len(parsed.pos) >= 2:
                    out.append(f"  Brief: {parsed.pos[1]}")
            case "ruling":
                scope = parsed.pos[0] if parsed.pos else ""
                out.append(f"[+{rel:.1f}s] ccu ruling {scope}{meta}")
                if len(parsed.pos) >= 2:
                    out.append(f"  Words: {parsed.pos[1]}")
            case "change":
                pr = parsed.pos[0] if parsed.pos else ""
                out.append(f"[+{rel:.1f}s] ccu change {pr}{meta}")
            case (
                "tell"
                | "ask"
                | "lane"
                | "curate"
                | "stop"
                | "reply"
                | "ask-parent"
                | "forward-to-parent"
                | "deliverable"
            ):
                args_str = " ".join(parsed.pos)
                out.append(f"[+{rel:.1f}s] ccu {parsed.subcmd} {args_str}{meta}")
            case _:
                out.append(f"[+{rel:.1f}s] {' '.join(call.argv)}")
    return "\n".join(out)


def execute_one_run(
    stamp: str,
    case: Case,
    config: ModelConfig,
    role_prompt: RolePrompt,
    prices: dict[str, Price],
    project_text: str,
    real_rg: str,
    repeat_index: int,
    repeat_total: int,
) -> dict[str, Any]:
    resolved_config = effective_config(config, role_prompt)
    suffix = Path(f"rep-{repeat_index}") if repeat_total > 1 else Path()
    scratch_base = SCRATCH_ROOT / stamp / case.id / resolved_config.name / suffix
    work_dir = scratch_base / "work"
    meta_dir = scratch_base / "meta"
    if scratch_base.exists():
        shutil.rmtree(scratch_base)
    work_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    for rel_path, text in case.stub_files.items():
        dest = work_dir / rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(text, encoding="utf-8")

    wake_payload = build_wake_payload(case)
    (meta_dir / "case.json").write_text(
        json.dumps({"projection": wake_payload["projection"], "show": case.stub_show}, ensure_ascii=False),
        encoding="utf-8",
    )
    (meta_dir / "stub.jsonl").write_text("", encoding="utf-8")
    (meta_dir / "seq").write_text("0", encoding="utf-8")

    argv, env, notes = prepare_invocation(case, resolved_config, role_prompt, work_dir, meta_dir, real_rg)
    stdin_bytes = json.dumps(wake_payload, ensure_ascii=False).encode("utf-8")

    start_wall = time.time()
    timed_out = False
    try:
        proc = subprocess.run(
            argv,
            input=stdin_bytes,
            capture_output=True,
            env=env,
            cwd=work_dir,
            timeout=RUN_TIMEOUT,
            check=False,
        )
        stdout_bytes, stderr_bytes, exit_code = proc.stdout, proc.stderr, proc.returncode
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        stdout_bytes = exc.stdout if isinstance(exc.stdout, bytes) else (exc.stdout or "").encode("utf-8")
        stderr_bytes = exc.stderr if isinstance(exc.stderr, bytes) else (exc.stderr or "").encode("utf-8")
        exit_code = -1
    wall_seconds = round(time.time() - start_wall, 3)

    match resolved_config.cli:
        case "claude":
            stream = parse_claude_stream(stdout_bytes)
        case "codex":
            stream = parse_codex_stream(stdout_bytes, resolved_config.model, prices)
        case "gemini":
            stream = parse_gemini_stream(stdout_bytes, resolved_config.model, prices)
        case other:
            raise ValueError(f"unsupported cli: {other}")

    stub_calls = load_stub_calls(meta_dir / "stub.jsonl")
    ccu_parsed = [p for call in stub_calls if (p := parse_ccu_call(call)) is not None]
    ccu_call_count = sum(1 for call in stub_calls if call.argv and call.argv[0] == "ccu")
    stub_reads = sum(1 for call in stub_calls if call.verb in READ_VERBS)
    total_reads = stub_reads + stream.builtin_reads

    first_post = next((c for c in ccu_parsed if c.subcmd in {"say", "decide", "page"}), None)
    seconds_to_first_post = round(max(0.0, first_post.wall - start_wall), 3) if first_post else None

    primary_ask = infer_primary_ask(case)
    seconds_to_first_reply: float | None = None
    if primary_ask is not None:
        targets = reply_targets_for_ask(case, primary_ask)
        first_reply = next((c for c in ccu_parsed if matches_reply(c, primary_ask, targets)), None)
        if first_reply is not None:
            seconds_to_first_reply = round(max(0.0, first_reply.wall - start_wall), 3)

    checks_detail, failed_checks = evaluate_checks(case, ccu_parsed, total_reads)
    rendered_actions = render_stub_log(stub_calls, start_wall)

    raw_dir = RESULTS_DIR / stamp / case.id / resolved_config.name / suffix
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "stream.jsonl").write_bytes(stdout_bytes)
    (raw_dir / "stderr.log").write_bytes(stderr_bytes)
    shutil.copy2(meta_dir / "stub.jsonl", raw_dir / "stub.jsonl")

    run_record: dict[str, Any] = {
        "stamp": stamp,
        "case": case.id,
        "config": resolved_config.name,
        "repeat": repeat_index,
        "cli": resolved_config.cli,
        "model": resolved_config.model,
        "effort": resolved_config.effort,
        "advisor": resolved_config.advisor,
        "plugin": resolved_config.plugin,
        "role": case.role,
        "wake_bytes": len(stdin_bytes),
        "start_wall": start_wall,
        "wall_seconds": wall_seconds,
        "seconds_to_first_post": seconds_to_first_post,
        "seconds_to_first_reply": seconds_to_first_reply,
        "tool_calls": stream.tool_calls,
        "ccu_calls": ccu_call_count,
        "reads": total_reads,
        "stub_reads": stub_reads,
        "builtin_reads": stream.builtin_reads,
        "input_tokens": stream.input_tokens,
        "output_tokens": stream.output_tokens,
        "cached_input_tokens": stream.cached_input_tokens,
        "cache_write_tokens": stream.cache_write_tokens,
        "first_call_input_tokens": stream.first_call_input_tokens,
        "dollars": stream.dollars,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "checks": checks_detail,
        "failed_checks": failed_checks,
        "rendered_actions": rendered_actions,
        "final_text": stream.final_text,
        "notes": notes,
        "raw_dir": str(raw_dir.relative_to(RESULTS_DIR)),
    }
    case_snapshot = {
        "id": case.id,
        "pattern": case.pattern,
        "from": case.source,
        "role": case.role,
        "wake": case.wake,
        "checks": case.checks,
        "good": list(case.good),
        "bad": list(case.bad),
        "project": project_text,
    }
    (raw_dir / "run.json").write_text(json.dumps(run_record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (raw_dir / "case.json").write_text(json.dumps(case_snapshot, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return run_record


def judge_schema(case_snapshot: dict[str, Any]) -> dict[str, Any]:
    good, bad = len(case_snapshot["good"]), len(case_snapshot["bad"])
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["good", "bad", "score", "reason"],
        "properties": {
            "good": {
                "type": "array",
                "minItems": good,
                "maxItems": good,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["item", "verdict"],
                    "properties": {
                        "item": {"type": "string"},
                        "verdict": {"type": "string", "enum": ["met", "missed"]},
                    },
                },
            },
            "bad": {
                "type": "array",
                "minItems": bad,
                "maxItems": bad,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["item", "verdict"],
                    "properties": {
                        "item": {"type": "string"},
                        "verdict": {"type": "string", "enum": ["hit", "avoided"]},
                    },
                },
            },
            "score": {"type": "integer", "minimum": 0, "maximum": 10},
            "reason": {"type": "string"},
        },
    }


def build_judge_input(case_snapshot: dict[str, Any], run_record: dict[str, Any]) -> str:
    wake = case_snapshot["wake"]
    checks_lines = [
        f"- {k}: {'PASS' if v['passed'] else 'FAIL'} ({v['detail']})"
        for k, v in (run_record.get("checks") or {}).items()
    ]
    good_lines = [f"{i + 1}. {item}" for i, item in enumerate(case_snapshot["good"])]
    bad_lines = [f"{i + 1}. {item}" for i, item in enumerate(case_snapshot["bad"])]
    final_text = (run_record.get("final_text") or "").strip()
    parts = [
        "# Project Context",
        case_snapshot["project"].strip(),
        "",
        "# Case",
        f"- id: {case_snapshot['id']}",
        f"- pattern: {case_snapshot['pattern']}",
        f"- role: {case_snapshot['role']}",
        f"- now: {wake.get('now', '')}",
        "",
        "# Wake Events",
        json.dumps(wake.get("events", []), indent=2, ensure_ascii=False),
        "",
        "# Relevant Projection (unpadded)",
        json.dumps(wake.get("projection", {}), indent=2, ensure_ascii=False),
        "",
        "# Run Summary",
        f"- exit_code: {run_record['exit_code']} (timed_out={run_record['timed_out']})",
        f"- wall_seconds: {run_record['wall_seconds']}",
        f"- seconds_to_first_post: {run_record['seconds_to_first_post']}",
        f"- seconds_to_first_reply: {run_record['seconds_to_first_reply']}",
        f"- tool_calls: {run_record['tool_calls']}",
        f"- ccu_calls: {run_record['ccu_calls']}",
        f"- reads: {run_record['reads']} (shell={run_record['stub_reads']}, builtin={run_record['builtin_reads']})",
        "",
        "# Deterministic Checks",
        "\n".join(checks_lines) if checks_lines else "(none)",
        "",
        "# Executed Actions",
        run_record["rendered_actions"],
    ]
    if final_text:
        parts.extend(["", "# Final Assistant Reply", final_text[:4000]])
    parts.extend(
        [
            "",
            "# Rubric",
            "## Good items (mark each 'met' or 'missed')",
            "\n".join(good_lines),
            "",
            "## Bad items (mark each 'hit' or 'avoided')",
            "\n".join(bad_lines),
        ]
    )
    return "\n".join(parts)


def extract_json_object(text: str) -> dict[str, Any]:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", cleaned, flags=re.DOTALL).strip()
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise ValueError(f"judge returned no JSON object: {text[:400]!r}")
    return json.loads(cleaned[start : end + 1])


def validate_verdict(verdict: dict[str, Any], case_snapshot: dict[str, Any]) -> dict[str, Any]:
    good = verdict.get("good")
    bad = verdict.get("bad")
    score = verdict.get("score")
    reason = verdict.get("reason")
    if not isinstance(good, list) or len(good) != len(case_snapshot["good"]):
        raise ValueError(f"judge good verdicts count mismatch: expected {len(case_snapshot['good'])}, got {good!r}")
    if not isinstance(bad, list) or len(bad) != len(case_snapshot["bad"]):
        raise ValueError(f"judge bad verdicts count mismatch: expected {len(case_snapshot['bad'])}, got {bad!r}")
    for entry in good:
        if entry.get("verdict") not in {"met", "missed"}:
            raise ValueError(f"invalid good verdict: {entry!r}")
    for entry in bad:
        if entry.get("verdict") not in {"hit", "avoided"}:
            raise ValueError(f"invalid bad verdict: {entry!r}")
    if not isinstance(score, int) or isinstance(score, bool) or not 0 <= score <= 10:
        raise ValueError(f"invalid score: {score!r}")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError(f"invalid reason: {reason!r}")
    return {
        "good": [
            {"item": expected, "verdict": entry["verdict"]}
            for expected, entry in zip(case_snapshot["good"], good)
        ],
        "bad": [
            {"item": expected, "verdict": entry["verdict"]}
            for expected, entry in zip(case_snapshot["bad"], bad)
        ],
        "score": score,
        "reason": reason.strip(),
    }


def judge_one_run(
    raw_dir: Path,
    judge_config: ModelConfig,
    prices: dict[str, Price],
    session_env: dict[str, str],
) -> dict[str, Any]:
    run_record = json.loads((raw_dir / "run.json").read_text(encoding="utf-8"))
    case_snapshot = json.loads((raw_dir / "case.json").read_text(encoding="utf-8"))
    prompt_text = build_judge_input(case_snapshot, run_record)
    schema = judge_schema(case_snapshot)

    with tempfile.TemporaryDirectory(prefix="ccu-eval-judge-") as scratch:
        scratch_dir = Path(scratch)
        work_dir = scratch_dir / "work"
        xdg_state = scratch_dir / "xdg_state"
        tmp_dir = scratch_dir / "tmp"
        work_dir.mkdir()
        xdg_state.mkdir()
        tmp_dir.mkdir()
        env = {
            "PATH": "/usr/bin:/bin",
            "XDG_STATE_HOME": str(xdg_state),
            "TMPDIR": str(tmp_dir),
            "LANG": "en_US.UTF-8",
            "LC_ALL": "en_US.UTF-8",
            "TERM": "dumb",
            "NO_COLOR": "1",
            "USER": os.environ.get("USER", ""),
        }
        start_wall = time.time()

        match judge_config.cli:
            case "claude":
                claude_bin = resolve_host_bin("claude")
                env["HOME"] = str(Path.home())
                env |= session_env
                settings = {
                    "autoMemoryEnabled": False,
                    "claudeMdExcludes": [str(Path.home() / ".claude" / "CLAUDE.md")],
                }
                argv = [
                    claude_bin,
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--model",
                    judge_config.model,
                    "--effort",
                    judge_config.effort,
                    "--tools",
                    "",
                    "--setting-sources",
                    "project,local",
                    "--strict-mcp-config",
                    "--mcp-config",
                    json.dumps({"mcpServers": {}}),
                    "--no-session-persistence",
                    "--settings",
                    json.dumps(settings),
                    "--json-schema",
                    json.dumps(schema),
                    "--append-system-prompt",
                    JUDGE_SYSTEM_PROMPT,
                ]
                proc = subprocess.run(
                    argv,
                    input=prompt_text.encode("utf-8"),
                    capture_output=True,
                    env=env,
                    cwd=work_dir,
                    timeout=JUDGE_TIMEOUT,
                    check=False,
                )
                if proc.returncode != 0:
                    err = proc.stderr.decode("utf-8", errors="replace")[-600:]
                    raise RuntimeError(f"judge {judge_config.name} exited {proc.returncode}: {err}")
                stream = parse_claude_stream(proc.stdout)
                structured: dict[str, Any] | None = None
                for line in proc.stdout.splitlines():
                    if not line.startswith(b"{"):
                        continue
                    event = json.loads(line)
                    if event.get("type") == "result" and isinstance(event.get("structured_output"), dict):
                        structured = event["structured_output"]
                raw_verdict = structured if structured is not None else extract_json_object(stream.final_text)

            case "codex":
                if "OPENAI_API_KEY" not in os.environ:
                    raise RuntimeError("OPENAI_API_KEY must be set in the environment for codex judge")
                codex_bin = resolve_host_bin("codex")
                codex_home = scratch_dir / "codex_home"
                fake_home = scratch_dir / "fake_home"
                codex_home.mkdir()
                fake_home.mkdir()
                schema_file = scratch_dir / "schema.json"
                output_file = scratch_dir / "verdict.json"
                schema_file.write_text(json.dumps(schema), encoding="utf-8")
                env["HOME"] = str(fake_home)
                env["CODEX_HOME"] = str(codex_home)
                env["OPENAI_API_KEY"] = os.environ["OPENAI_API_KEY"]
                flags = ("--sandbox", "read-only", "--ephemeral", "-C", str(work_dir))
                tail = ("--output-schema", str(schema_file), "-o", str(output_file))
                argv = codex.argv(
                    judge_config.model,
                    judge_config.effort,
                    JUDGE_SYSTEM_PROMPT,
                    hooks=False,
                    binary=codex_bin,
                    flags=flags,
                    tail=tail,
                )
                proc = subprocess.run(
                    argv,
                    input=prompt_text.encode("utf-8"),
                    capture_output=True,
                    env=env,
                    cwd=work_dir,
                    timeout=JUDGE_TIMEOUT,
                    check=False,
                )
                if proc.returncode != 0:
                    err = proc.stderr.decode("utf-8", errors="replace")[-600:]
                    raise RuntimeError(f"judge {judge_config.name} exited {proc.returncode}: {err}")
                stream = parse_codex_stream(proc.stdout, judge_config.model, prices)
                text = output_file.read_text(encoding="utf-8") if output_file.exists() else stream.final_text
                raw_verdict = extract_json_object(text)

            case "gemini":
                gemini_cmd = resolve_gemini_cmd()
                gemini_home = scratch_dir / "gemini_home"
                system_md = scratch_dir / "system.md"
                system_md.write_text(
                    f"{JUDGE_SYSTEM_PROMPT}\n\nRequired JSON Schema:\n{json.dumps(schema, indent=2)}\n",
                    encoding="utf-8",
                )
                write_gemini_settings(
                    gemini_home / ".gemini" / "settings.json",
                    judge_config.model,
                    judge_config.effort,
                    GEMINI_JUDGE_EXCLUDED_TOOLS,
                )
                env["HOME"] = str(Path.home())
                env["GEMINI_CLI_HOME"] = str(gemini_home)
                env["GEMINI_SYSTEM_MD"] = str(system_md)
                argv = [
                    *gemini_cmd,
                    "-m",
                    judge_config.model,
                    "-e",
                    "none",
                    "-o",
                    "stream-json",
                    "--skip-trust",
                    "-p",
                    "",
                ]
                proc = subprocess.run(
                    argv,
                    input=prompt_text.encode("utf-8"),
                    capture_output=True,
                    env=env,
                    cwd=work_dir,
                    timeout=JUDGE_TIMEOUT,
                    check=False,
                )
                if proc.returncode != 0:
                    err = proc.stderr.decode("utf-8", errors="replace")[-600:]
                    raise RuntimeError(f"judge {judge_config.name} exited {proc.returncode}: {err}")
                stream = parse_gemini_stream(proc.stdout, judge_config.model, prices)
                raw_verdict = extract_json_object(stream.final_text)

            case other:
                raise ValueError(f"unsupported judge cli: {other}")

        wall_seconds = round(time.time() - start_wall, 3)

    verdict = validate_verdict(raw_verdict, case_snapshot)
    judged = {
        "judge": judge_config.name,
        "cli": judge_config.cli,
        "model": judge_config.model,
        "effort": judge_config.effort,
        "case": run_record["case"],
        "config": run_record["config"],
        "repeat": run_record["repeat"],
        "wall_seconds": wall_seconds,
        "dollars": stream.dollars,
        **verdict,
    }
    (raw_dir / f"judge-{judge_config.name}.json").write_text(
        json.dumps(judged, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return judged


def run_key(case_id: str, config_name: str, repeat: int) -> str:
    return f"{case_id}::{config_name}::{repeat}"


def compute_agreement(
    judgings: dict[str, dict[str, Any]],
    configs_order: list[str],
    cases_order: list[str],
) -> list[dict[str, Any]]:
    names = list(judgings.keys())
    pairs: list[dict[str, Any]] = []
    for i in range(len(names)):
        for j in range(i + 1, len(names)):
            a_name, b_name = names[i], names[j]
            a_runs = judgings[a_name]["runs"]
            b_runs = judgings[b_name]["runs"]
            shared = sorted(set(a_runs) & set(b_runs))
            if not shared:
                continue
            good_same = good_total = 0
            bad_same = bad_total = 0
            score_diffs: list[int] = []
            for key in shared:
                va, vb = a_runs[key], b_runs[key]
                for ga, gb in zip(va["good"], vb["good"]):
                    good_total += 1
                    good_same += int(ga["verdict"] == gb["verdict"])
                for ba, bb in zip(va["bad"], vb["bad"]):
                    bad_total += 1
                    bad_same += int(ba["verdict"] == bb["verdict"])
                score_diffs.append(abs(int(va["score"]) - int(vb["score"])))
            total_items = good_total + bad_total
            total_same = good_same + bad_same

            def rank_configs(j_runs: dict[str, Any]) -> list[str]:
                totals: dict[str, float] = {}
                for cfg in configs_order:
                    case_scores: list[float] = []
                    for cid in cases_order:
                        vals = [
                            float(v["score"])
                            for v in j_runs.values()
                            if v["case"] == cid and v["config"] == cfg
                        ]
                        if vals:
                            case_scores.append(statistics.median(vals))
                    totals[cfg] = sum(case_scores)
                return sorted(configs_order, key=lambda c: (-totals.get(c, -1.0), c))

            rank_a = rank_configs(a_runs)
            rank_b = rank_configs(b_runs)
            pairs.append(
                {
                    "judge_a": a_name,
                    "judge_b": b_name,
                    "shared_runs": len(shared),
                    "item_agreement": round(total_same / total_items, 4) if total_items else None,
                    "good_agreement": round(good_same / good_total, 4) if good_total else None,
                    "bad_agreement": round(bad_same / bad_total, 4) if bad_total else None,
                    "mean_abs_score_diff": round(statistics.fmean(score_diffs), 3),
                    "within_1_rate": round(sum(d <= 1 for d in score_diffs) / len(score_diffs), 4),
                    "exact_score_rate": round(sum(d == 0 for d in score_diffs) / len(score_diffs), 4),
                    "rank_a": rank_a,
                    "rank_b": rank_b,
                    "same_rank": rank_a == rank_b,
                }
            )
    return pairs


def aggregate_cell(
    runs: list[dict[str, Any]],
    active_judging: dict[str, Any] | None,
) -> dict[str, Any]:
    verdicts = []
    if active_judging is not None:
        j_runs = active_judging["runs"]
        for r in runs:
            key = run_key(r["case"], r["config"], r["repeat"])
            if key in j_runs:
                verdicts.append(j_runs[key])
    scores = [int(v["score"]) for v in verdicts]
    score = round(statistics.median(scores), 2) if scores else None
    any_bad_hit = any(any(b["verdict"] == "hit" for b in v["bad"]) for v in verdicts)
    failed_checks = sorted({chk for r in runs for chk in r.get("failed_checks", ())})
    return {
        "score": score,
        "scores": scores,
        "any_bad_hit": any_bad_hit,
        "failed_checks": failed_checks,
        "verdicts": verdicts,
    }


def compute_rollups(
    runs: list[dict[str, Any]],
    configs_order: list[str],
    cases_order: list[str],
    active_judging: dict[str, Any] | None,
) -> tuple[dict[str, dict[str, dict[str, Any]]], dict[str, dict[str, Any]]]:
    cells: dict[str, dict[str, dict[str, Any]]] = {}
    for cid in cases_order:
        cells[cid] = {}
        for cfg in configs_order:
            matching = [r for r in runs if r["case"] == cid and r["config"] == cfg]
            if matching:
                cells[cid][cfg] = aggregate_cell(matching, active_judging)

    rollups: dict[str, dict[str, Any]] = {}
    for cfg in configs_order:
        cfg_runs = [r for r in runs if r["config"] == cfg]
        case_scores = [
            cells[cid][cfg]["score"]
            for cid in cases_order
            if cfg in cells[cid] and cells[cid][cfg]["score"] is not None
        ]
        bad_hit_cases = sum(
            1 for cid in cases_order if cfg in cells[cid] and cells[cid][cfg]["any_bad_hit"]
        )
        failed_checks_total = sum(len(r.get("failed_checks", ())) for r in cfg_runs)
        walls = [float(r["wall_seconds"]) for r in cfg_runs]
        replies = [float(r["seconds_to_first_reply"]) for r in cfg_runs if r.get("seconds_to_first_reply") is not None]
        tools = [int(r["tool_calls"]) for r in cfg_runs]
        dollars_vals = [float(r["dollars"]) for r in cfg_runs if r.get("dollars") is not None]
        has_all_dollars = bool(cfg_runs) and len(dollars_vals) == len(cfg_runs)
        rollups[cfg] = {
            "total_score": round(sum(case_scores), 2) if case_scores else None,
            "max_score": 10 * len(case_scores) if case_scores else 10 * len(cases_order),
            "bad_hit_cases": bad_hit_cases,
            "failed_checks": failed_checks_total,
            "median_seconds": round(statistics.median(walls), 2) if walls else None,
            "median_first_reply_seconds": round(statistics.median(replies), 2) if replies else None,
            "median_tool_calls": round(statistics.median(tools), 1) if tools else None,
            "total_dollars": round(sum(dollars_vals), 4) if has_all_dollars else None,
            "total_input_tokens": sum(int(r["input_tokens"]) for r in cfg_runs),
            "total_output_tokens": sum(int(r["output_tokens"]) for r in cfg_runs),
            "total_wall_seconds": round(sum(walls), 2) if walls else 0.0,
        }
    return cells, rollups


def compute_regressions(
    cells: dict[str, dict[str, dict[str, Any]]],
    baseline: dict[str, Any],
    cases_order: list[str],
    configs_order: list[str],
) -> tuple[dict[str, dict[str, str]], list[dict[str, Any]]]:
    base_cells = baseline.get("cells") or {}
    deltas: dict[str, dict[str, str]] = {}
    worse: list[dict[str, Any]] = []
    for cid in cases_order:
        deltas[cid] = {}
        for cfg in configs_order:
            curr = cells.get(cid, {}).get(cfg)
            prev = base_cells.get(cid, {}).get(cfg)
            if curr is None or prev is None:
                deltas[cid][cfg] = "—"
                continue
            reasons: list[str] = []
            parts: list[str] = []
            curr_s, prev_s = curr.get("score"), prev.get("score")
            if curr_s is not None and prev_s is not None:
                diff = round(float(curr_s) - float(prev_s), 2)
                sign = "+" if diff > 0 else ""
                parts.append(f"{sign}{diff:g}")
                if diff < 0:
                    reasons.append(f"score {prev_s:g} -> {curr_s:g}")
            new_fails = sorted(set(curr.get("failed_checks", ())) - set(prev.get("failed_checks", ())))
            if new_fails:
                parts.append(f"NEW FAIL({','.join(new_fails)})")
                reasons.append(f"new failed checks: {', '.join(new_fails)}")
            if curr.get("any_bad_hit") and not prev.get("any_bad_hit"):
                parts.append("NEW BAD")
                reasons.append("newly hit bad rubric item")
            deltas[cid][cfg] = " ".join(parts) if parts else "0"
            if reasons:
                worse.append({"case": cid, "config": cfg, "reasons": reasons})
    return deltas, worse


def format_cell(cell: dict[str, Any] | None) -> str:
    if cell is None:
        return "—"
    parts: list[str] = []
    if cell["score"] is not None:
        if len(cell["scores"]) > 1:
            seq = ",".join(str(s) for s in cell["scores"])
            parts.append(f"{cell['score']:g}/10 ({seq})")
        else:
            parts.append(f"{cell['score']:g}/10")
    else:
        parts.append("unjudged")
    if cell["any_bad_hit"]:
        parts.append("BAD")
    if cell["failed_checks"]:
        parts.append(f"FAIL:{','.join(cell['failed_checks'])}")
    return " ".join(parts)


def render_markdown(summary: dict[str, Any], baseline_label: str | None) -> str:
    configs = summary["configs"]
    cases = summary["cases"]
    cells = summary["cells"]
    rollups = summary["rollups"]
    deltas = summary.get("deltas")
    regressions = summary.get("regressions")
    active_judge = summary.get("active_judge")

    lines = [
        f"# Eval Results: {summary['stamp']}",
        "",
        f"- Package: `{summary['package']}`",
        f"- Judge: `{active_judge}`" if active_judge else "- Judge: none (`--no-judge`)",
        f"- Repeats: {summary['repeat']}",
    ]
    if baseline_label:
        lines.append(f"- Baseline: `{baseline_label}`")
    lines.extend(["", "## Cases × Configs", ""])

    if deltas is not None:
        header = ["Case"]
        for cfg in configs:
            header.extend([cfg, f"Δ {cfg}"])
    else:
        header = ["Case", *configs]
    lines.append("| " + " | ".join(header) + " |")
    lines.append("| " + " | ".join("---" for _ in header) + " |")
    for cid in cases:
        row = [cid]
        for cfg in configs:
            row.append(format_cell(cells.get(cid, {}).get(cfg)))
            if deltas is not None:
                row.append(deltas.get(cid, {}).get(cfg, "—"))
        lines.append("| " + " | ".join(row) + " |")

    if regressions is not None:
        lines.extend(["", "## Regressions", ""])
        if not regressions:
            lines.append("None.")
        else:
            for item in regressions:
                lines.append(f"- `{item['case']}` / `{item['config']}`: {'; '.join(item['reasons'])}")

    lines.extend(["", "## Per-Config Summary", ""])
    cols = [
        "Config",
        "Total Score",
        "Bad Hits",
        "Failed Checks",
        "Median s",
        "Median 1st Reply s",
        "Median Tools",
        "Total $",
        "Total Wall s",
    ]
    lines.append("| " + " | ".join(cols) + " |")
    lines.append("| " + " | ".join("---" for _ in cols) + " |")
    for cfg in configs:
        r = rollups[cfg]
        score_s = f"{r['total_score']:g}/{r['max_score']}" if r["total_score"] is not None else "—"
        med_s = f"{r['median_seconds']:.1f}" if r["median_seconds"] is not None else "—"
        rep_s = f"{r['median_first_reply_seconds']:.1f}" if r["median_first_reply_seconds"] is not None else "—"
        tools_s = f"{r['median_tool_calls']:g}" if r["median_tool_calls"] is not None else "—"
        dollars_s = (
            f"${r['total_dollars']:.4f}"
            if r["total_dollars"] is not None
            else f"— ({r['total_input_tokens']:,} in / {r['total_output_tokens']:,} out)"
        )
        wall_s = f"{r['total_wall_seconds']:.1f}"
        lines.append(
            "| "
            + " | ".join(
                [
                    cfg,
                    score_s,
                    str(r["bad_hit_cases"]),
                    str(r["failed_checks"]),
                    med_s,
                    rep_s,
                    tools_s,
                    dollars_s,
                    wall_s,
                ]
            )
            + " |"
        )

    if agreement := summary.get("agreement"):
        lines.extend(["", "## Judge Agreement", ""])
        ag_cols = [
            "Judge A",
            "Judge B",
            "Shared Runs",
            "Item Agree",
            "Good Agree",
            "Bad Agree",
            "Mean |ΔScore|",
            "Within 1",
            "Same Rank",
        ]
        lines.append("| " + " | ".join(ag_cols) + " |")
        lines.append("| " + " | ".join("---" for _ in ag_cols) + " |")
        def pct(v: float | None) -> str:
            return f"{v * 100:.1f}%" if v is not None else "—"

        for pair in agreement:
            rank_cmp = (
                "yes"
                if pair["same_rank"]
                else f"no ({' > '.join(pair['rank_a'])} vs {' > '.join(pair['rank_b'])})"
            )
            lines.append(
                "| "
                + " | ".join(
                    [
                        pair["judge_a"],
                        pair["judge_b"],
                        str(pair["shared_runs"]),
                        pct(pair["item_agreement"]),
                        pct(pair["good_agreement"]),
                        pct(pair["bad_agreement"]),
                        f"{pair['mean_abs_score_diff']:.2f}",
                        pct(pair["within_1_rate"]),
                        rank_cmp,
                    ]
                )
                + " |"
            )

    notes = summary.get("notes") or {}
    lines.extend(["", "## Notes", ""])
    if not any(notes.values()):
        lines.append("None.")
    else:
        for cfg in configs:
            cfg_notes = notes.get(cfg) or []
            if cfg_notes:
                lines.append(f"- `{cfg}`: " + "; ".join(cfg_notes))
            else:
                lines.append(f"- `{cfg}`: standard claude CLI isolation and appended system prompt + skills.")
    return "\n".join(lines) + "\n"


def resolve_against(against_arg: str | None) -> tuple[dict[str, Any] | None, str | None]:
    if against_arg is not None and against_arg.lower() == "none":
        return None, None
    path = Path(against_arg) if against_arg else (BASELINE_FILE if BASELINE_FILE.exists() else None)
    if path is None:
        return None, None
    return json.loads(path.read_text(encoding="utf-8")), str(path)


def write_summary(
    stamp: str,
    package: str,
    repeat: int,
    cases_order: list[str],
    configs_order: list[str],
    runs: list[dict[str, Any]],
    judgings: dict[str, dict[str, Any]],
    active_judge: str | None,
    against_arg: str | None,
) -> tuple[Path, Path, dict[str, Any]]:
    active = judgings.get(active_judge) if active_judge else None
    cells, rollups = compute_rollups(runs, configs_order, cases_order, active)
    baseline, baseline_label = resolve_against(against_arg)
    deltas, regressions = (
        compute_regressions(cells, baseline, cases_order, configs_order) if baseline is not None else (None, None)
    )
    agreement = compute_agreement(judgings, configs_order, cases_order) if len(judgings) >= 2 else []
    notes_by_config: dict[str, list[str]] = {}
    for cfg in configs_order:
        seen: list[str] = []
        for r in runs:
            if r["config"] == cfg:
                for note in r.get("notes", ()):
                    if note not in seen:
                        seen.append(note)
        notes_by_config[cfg] = seen

    summary: dict[str, Any] = {
        "stamp": stamp,
        "package": package,
        "repeat": repeat,
        "cases": cases_order,
        "configs": configs_order,
        "active_judge": active_judge,
        "cells": cells,
        "rollups": rollups,
        "notes": notes_by_config,
        "runs": runs,
        "judgings": judgings,
        "agreement": agreement,
    }
    if deltas is not None:
        summary["baseline"] = baseline_label
        summary["deltas"] = deltas
        summary["regressions"] = regressions

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = RESULTS_DIR / f"{stamp}.json"
    md_path = RESULTS_DIR / f"{stamp}.md"
    json_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(summary, baseline_label), encoding="utf-8")
    return json_path, md_path, summary


def resolve_judge_config(
    judge_name: str | None,
    configs: dict[str, ModelConfig],
    default_judge: ModelConfig,
) -> ModelConfig:
    if not judge_name or judge_name == default_judge.name:
        return default_judge
    if judge_name in configs:
        return configs[judge_name]
    raise ValueError(
        f"unknown judge config {judge_name!r}; expected {default_judge.name!r} or one of {sorted(configs)}"
    )


def run_judging(
    raw_dirs: list[Path],
    judge_config: ModelConfig,
    prices: dict[str, Price],
    session_env: dict[str, str],
    jobs: int,
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        futures = {
            pool.submit(judge_one_run, raw_dir, judge_config, prices, session_env): raw_dir
            for raw_dir in raw_dirs
        }
        for future in as_completed(futures):
            verdict = future.result()
            key = run_key(verdict["case"], verdict["config"], verdict["repeat"])
            results[key] = verdict
    return {
        "judge": judge_config.name,
        "cli": judge_config.cli,
        "model": judge_config.model,
        "effort": judge_config.effort,
        "runs": results,
    }


def resolve_stamp_dir(stamp_arg: str) -> tuple[str, Path, Path]:
    candidate = Path(stamp_arg)
    if candidate.is_file() and candidate.suffix == ".json":
        stamp = candidate.stem
        return stamp, candidate.parent / stamp, candidate
    if candidate.is_dir():
        stamp = candidate.name
        return stamp, candidate, candidate.parent / f"{stamp}.json"
    return stamp_arg, RESULTS_DIR / stamp_arg, RESULTS_DIR / f"{stamp_arg}.json"


def cmd_run(args: argparse.Namespace) -> int:
    """Execute coordinator runs, judge them unless ``--no-judge``, and write summaries."""
    configs_map, default_judge, prices = load_models()
    selected_configs = [c.strip() for c in args.configs.split(",") if c.strip()] if args.configs else list(configs_map)
    missing_cfgs = [c for c in selected_configs if c not in configs_map]
    if missing_cfgs:
        raise ValueError(f"unknown configs: {', '.join(missing_cfgs)}")
    selected_cases = [c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None
    cases = load_cases(selected_cases)
    package = Path(args.package).resolve()
    jobs = min(max(1, args.jobs), MAX_JOBS)
    repeat = max(1, args.repeat)
    stamp = args.stamp or datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S")
    project_text = PROJECT_FILE.read_text(encoding="utf-8")
    real_rg = resolve_host_bin("rg", required=False)

    roles = sorted({case.role for case in cases})
    role_prompts = {role: load_role_prompt(package, role, PROJECT_FILE) for role in roles}

    work_items = [
        (case, configs_map[cfg_name], role_prompts[case.role], rep)
        for case in cases
        for cfg_name in selected_configs
        for rep in range(1, repeat + 1)
    ]

    runs: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        futures = [
            pool.submit(
                execute_one_run,
                stamp,
                case,
                cfg,
                rp,
                prices,
                project_text,
                real_rg,
                rep,
                repeat,
            )
            for case, cfg, rp, rep in work_items
        ]
        for future in as_completed(futures):
            runs.append(future.result())

    order_case = {c.id: i for i, c in enumerate(cases)}
    order_cfg = {c: i for i, c in enumerate(selected_configs)}
    runs.sort(key=lambda r: (order_case[r["case"]], order_cfg[r["config"]], r["repeat"]))

    judgings: dict[str, dict[str, Any]] = {}
    active_judge: str | None = None
    if not args.no_judge:
        judge_cfg = resolve_judge_config(args.judge, configs_map, default_judge)
        session_env = next(iter(role_prompts.values())).session_env
        raw_dirs = [RESULTS_DIR / r["raw_dir"] for r in runs]
        judgings[judge_cfg.name] = run_judging(raw_dirs, judge_cfg, prices, session_env, jobs)
        active_judge = judge_cfg.name

    json_path, md_path, _ = write_summary(
        stamp=stamp,
        package=str(package),
        repeat=repeat,
        cases_order=[c.id for c in cases],
        configs_order=selected_configs,
        runs=runs,
        judgings=judgings,
        active_judge=active_judge,
        against_arg=args.against,
    )
    print(md_path.read_text(encoding="utf-8"))
    print(f"Wrote {json_path} and {md_path}")
    return 0


def cmd_judge(args: argparse.Namespace) -> int:
    """Judge or re-judge stored runs for ``<stamp>`` and update summary artifacts."""
    configs_map, default_judge, prices = load_models()
    judge_cfg = resolve_judge_config(args.judge, configs_map, default_judge)
    jobs = min(max(1, args.jobs), MAX_JOBS)
    stamp, stamp_dir, summary_json = resolve_stamp_dir(args.stamp)
    if not stamp_dir.is_dir():
        raise FileNotFoundError(f"no raw run directory found at {stamp_dir}")

    raw_dirs = sorted(p.parent for p in stamp_dir.rglob("run.json"))
    if not raw_dirs:
        raise FileNotFoundError(f"no run.json files found under {stamp_dir}")

    existing = json.loads(summary_json.read_text(encoding="utf-8")) if summary_json.exists() else {}
    runs = existing.get("runs") or [json.loads((d / "run.json").read_text(encoding="utf-8")) for d in raw_dirs]
    cases_order = existing.get("cases") or sorted({r["case"] for r in runs})
    configs_order = existing.get("configs") or sorted({r["config"] for r in runs})
    repeat = int(existing.get("repeat") or max((int(r.get("repeat", 1)) for r in runs), default=1))
    package = str(existing.get("package") or REPO_ROOT)
    judgings: dict[str, dict[str, Any]] = dict(existing.get("judgings") or {})

    profiles = tomllib.loads((REPO_ROOT / "cc_unichat" / "profiles.toml").read_text(encoding="utf-8"))
    judgings[judge_cfg.name] = run_judging(raw_dirs, judge_cfg, prices, profiles["session"]["env"], jobs)

    json_path, md_path, _ = write_summary(
        stamp=stamp,
        package=package,
        repeat=repeat,
        cases_order=cases_order,
        configs_order=configs_order,
        runs=runs,
        judgings=judgings,
        active_judge=judge_cfg.name,
        against_arg=args.against,
    )
    print(md_path.read_text(encoding="utf-8"))
    print(f"Wrote {json_path} and {md_path}")
    return 0


def load_drives_module() -> Any:
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from evals import drives

    return drives


def _parse_drive_cli_args(
    args: argparse.Namespace,
    drives: Any,
) -> tuple[list[str] | None, tuple[str, ...], Path, Path]:
    selected = [c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None
    configs = (
        tuple(c.strip() for c in args.configs.split(",") if c.strip())
        if args.configs
        else drives.TARGET_CONFIGS
    )
    models_file = Path(args.models) if args.models else MODELS_FILE
    profiles_file = Path(args.profiles) if args.profiles else drives.PROFILES_FILE
    return selected, configs, models_file, profiles_file


def _staged_summary_dict(staged: Any, drives: Any) -> dict[str, Any]:
    judge_report = staged.judge_limit_report()
    return {
        "scripted_gold_checks": staged.scripted_gold_checks,
        "smoke_runs": staged.smoke_runs,
        "extra_smoke_runs": staged.extra_smoke_runs,
        "matched_pilot_runs": len(staged.match_plan.runs),
        "scored_matched_runs": staged.scored_matched_runs,
        "total_model_runs": staged.total_model_runs,
        "total_planned_runs": staged.total_planned_runs,
        "total_runs_including_scripted": staged.total_runs_including_scripted,
        "dual_judge_calls_max": staged.dual_judge_calls_max,
        "max_matched_judge_calls": drives.MAX_MATCHED_JUDGE_CALLS,
        "judge_limit_compatible": judge_report.compatible,
        "judge_limit": judge_report.to_dict(),
        "stages": {
            s.id: {"scripted_checks": len(s.scripted_checks), "runs": len(s.runs)} for s in staged.stages
        },
    }


def cmd_drives_validate(args: argparse.Namespace) -> int:
    """Validate offline multi-wake drive fixtures, reference graphs, completion orders, and real provider configs."""
    drives = load_drives_module()
    selected, configs, models_file, profiles_file = _parse_drive_cli_args(args, drives)
    plan = None
    staged = None
    cases: list[Any] = []
    try:
        cases = drives.load_drive_cases(selected)
    except (ValueError, KeyError, OSError) as exc:
        unique_errors = [str(exc)]
    else:
        full_pilot = selected is None and args.repeat == drives.PRICED_PILOT_REPEATS
        plan, staged, unique_errors = drives.validate_drive_plan(
            cases,
            configs=configs,
            repeats=args.repeat,
            staged=False,
            require_full_pilot=full_pilot,
            models_file=models_file,
            profiles_file=profiles_file,
        )

    staged_summary = _staged_summary_dict(staged, drives) if staged is not None else None
    payload = {
        "ok": not unique_errors,
        "cases": [c.id for c in cases],
        "configs": list(plan.configs) if plan is not None else list(configs),
        "arm_keys": list(plan.arm_keys) if plan is not None else [],
        "orders": list(plan.orders) if plan is not None else list(drives.REQUIRED_ORDERS),
        "repeats": args.repeat,
        "planned_runs": len(plan.runs) if plan is not None else 0,
        "dual_judge_calls_max": plan.dual_judge_calls_max if plan is not None else 0,
        "max_matched_judge_calls": drives.MAX_MATCHED_JUDGE_CALLS,
        "judge_limit": plan.judge_limit_report().to_dict() if plan is not None else None,
        "budget_ceiling_usd": drives.PILOT_BUDGET_CEILING_USD,
        "live_execution_authorized": False,
        "resolved_targets": [t.to_dict() for t in plan.resolved_targets] if plan is not None else [],
        "staged_summary": staged_summary,
        "errors": unique_errors,
    }
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0 if not unique_errors else 1


def cmd_drives_plan(args: argparse.Namespace) -> int:
    """Print the matched offline drive comparison plan without executing any model or judge calls."""
    drives = load_drives_module()
    selected, configs, models_file, profiles_file = _parse_drive_cli_args(args, drives)
    plan = None
    staged = None
    cases: list[Any] = []
    try:
        cases = drives.load_drive_cases(selected)
    except (ValueError, KeyError, OSError) as exc:
        unique_errors = [str(exc)]
    else:
        full_pilot = selected is None and args.repeat == drives.PRICED_PILOT_REPEATS
        plan, staged, unique_errors = drives.validate_drive_plan(
            cases,
            configs=configs,
            repeats=args.repeat,
            staged=args.staged,
            require_full_pilot=full_pilot,
            models_file=models_file,
            profiles_file=profiles_file,
        )

    target = staged if args.staged else plan
    if unique_errors or target is None:
        if target is not None:
            payload = target.to_dict() | {"ok": False, "errors": unique_errors}
        else:
            payload = {
                "ok": False,
                "cases": [c.id for c in cases],
                "configs": list(configs),
                "repeats": args.repeat,
                "max_matched_judge_calls": drives.MAX_MATCHED_JUDGE_CALLS,
                "judge_limit": plan.judge_limit_report().to_dict() if plan is not None else None,
                "budget_ceiling_usd": drives.PILOT_BUDGET_CEILING_USD,
                "live_execution_authorized": False,
                "errors": unique_errors,
            }
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 1
    print(json.dumps(target.to_dict(), indent=2, ensure_ascii=False))
    return 0


def cmd_drives_budget(args: argparse.Namespace) -> int:
    """Validate offline matched-group budget admission under the $1,250 ceiling and existing judge limits."""
    drives = load_drives_module()
    selected, configs, models_file, profiles_file = _parse_drive_cli_args(args, drives)

    def emit_refusal(
        errors: list[str],
        *,
        staged_plan: Any = None,
        reasons: list[str] | None = None,
        requested_ceiling: float | None = None,
    ) -> int:
        judge_report = staged_plan.judge_limit_report() if staged_plan is not None else None
        inc_reasons = list(reasons or [])
        if judge_report is not None and not judge_report.compatible and "judge_limit_exceeded" not in inc_reasons:
            inc_reasons.append("judge_limit_exceeded")
        if not inc_reasons:
            inc_reasons.append("invalid_budget_input")
        payload: dict[str, Any] = {
            "ok": False,
            "status": "incomplete",
            "complete": False,
            "incomplete": True,
            "incomplete_reasons": inc_reasons,
            "ceiling_usd": drives.PILOT_BUDGET_CEILING_USD,
            "max_judge_calls": drives.MAX_MATCHED_JUDGE_CALLS,
            "judge_limit_compatible": judge_report.compatible if judge_report is not None else False,
            "judge_limit": judge_report.to_dict() if judge_report is not None else None,
            "admitted_groups": [],
            "arms_dropped": [],
            "live_execution_authorized": False,
            "errors": list(dict.fromkeys(errors)),
        }
        if requested_ceiling is not None:
            payload["requested_ceiling_usd"] = requested_ceiling
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 1

    try:
        cases = drives.load_drive_cases(selected)
    except (ValueError, KeyError, OSError) as exc:
        return emit_refusal([str(exc)])

    full_pilot = selected is None
    _plan, staged, unique_errors = drives.validate_drive_plan(
        cases,
        configs=configs,
        repeats=drives.PRICED_PILOT_REPEATS,
        staged=True,
        require_full_pilot=full_pilot,
        models_file=models_file,
        profiles_file=profiles_file,
    )
    if staged is None:
        return emit_refusal(unique_errors, reasons=["invalid_plan"])

    judge_incompat = staged.judge_limit_report().incompatibility
    non_judge_errors = [err for err in unique_errors if err != judge_incompat]
    if non_judge_errors:
        return emit_refusal(unique_errors, staged_plan=staged, reasons=["invalid_plan"])

    try:
        drives.PilotBudgetGate(staged.match_plan.arm_keys, ceiling_usd=args.ceiling)
        raw_estimates = json.loads(Path(args.estimates).read_text(encoding="utf-8")) if args.estimates else {}
        parsed = drives.parse_budget_estimates_payload(raw_estimates)
        result = drives.evaluate_staged_pilot_budget(
            staged,
            ceiling_usd=args.ceiling,
            **parsed,
        )
    except (ValueError, KeyError, OSError, json.JSONDecodeError) as exc:
        msg = str(exc)
        is_ceiling = "exceeds hard pilot ceiling" in msg
        return emit_refusal(
            [msg],
            staged_plan=staged,
            reasons=["budget_ceiling_exceeded"] if is_ceiling else ["invalid_budget_input"],
            requested_ceiling=args.ceiling if is_ceiling else None,
        )

    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if result["complete"] else 1


def cmd_drives_score(args: argparse.Namespace) -> int:
    """Score one offline drive trace JSON file against its case's reference graph."""
    drives = load_drives_module()
    raw = json.loads(Path(args.trace).read_text(encoding="utf-8"))
    trace = drives.DriveTrace.from_dict(raw)
    case = drives.load_drive_cases([trace.case_id])[0]
    metrics = drives.score_trace(case, trace)
    print(json.dumps(metrics.to_dict(), indent=2, ensure_ascii=False))
    return 0


def cmd_drives_blind(args: argparse.Namespace) -> int:
    """Build anonymized dual-judge packets and a separate sealed blind key from offline trace JSON files."""
    drives = load_drives_module()
    traces: list[Any] = []
    for raw_path in args.traces:
        p = Path(raw_path)
        files = sorted(p.glob("*.json")) if p.is_dir() else [p]
        for file_path in files:
            loaded = json.loads(file_path.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                traces.extend(drives.DriveTrace.from_dict(item) for item in loaded)
            else:
                traces.append(drives.DriveTrace.from_dict(loaded))
    cases_by_id = {c.id: c for c in drives.load_drive_cases()}
    bundle = drives.build_blind_bundle(cases_by_id, traces, seed=args.seed)
    written = drives.write_blind_bundle(bundle, Path(args.out))
    print(json.dumps({k: str(v) for k, v in written.items()}, indent=2, ensure_ascii=False))
    return 0


def cmd_drives_seams(_args: argparse.Namespace) -> int:
    """Print the runtime adapter seams separating the offline harness from live execution."""
    drives = load_drives_module()
    print(json.dumps([s.to_dict() for s in drives.REMAINING_SEAMS], indent=2, ensure_ascii=False))
    return 0


def cmd_drives_gaps(_args: argparse.Namespace) -> int:
    """Print detected runtime capabilities and verified integration gaps (offline only)."""
    drives = load_drives_module()
    payload = {
        "capabilities": drives.detect_runtime_capabilities().to_dict(),
        "live_execution_authorized": False,
        "integration_gaps": [g.to_dict() for g in drives.INTEGRATION_GAPS],
    }
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


def cmd_drives_check_gold(args: argparse.Namespace) -> int:
    """Run scripted gold fixtures against the candidate runtime in disposable offline SQLite stores."""
    drives = load_drives_module()
    selected = [c.strip() for c in args.cases.split(",") if c.strip()] if args.cases else None
    cases = drives.load_drive_cases(selected)
    resolved = drives.resolve_target_configs((drives.TARGET_CONFIGS[0],))
    cfg = resolved[0].config
    results = []
    for case in cases:
        res = drives.run_scripted_drive_offline(
            case,
            args.order,
            cfg,
            repeat=1 if args.order == "order-a" else 2,
            wave_mode=args.wave_mode,
        )
        results.append(res.to_summary_dict())
    payload = {
        "ok": all(
            r["replay_state_matches"]
            and r["order_matched"]
            and not r["unmatched_wave_items"]
            and not r["wave_reassignments"]
            and not r["impossible_waves"]
            for r in results
        ),
        "order": args.order,
        "wave_mode": args.wave_mode,
        "live_execution_authorized": False,
        "runs": results,
    }
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0 if payload["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Coordinator eval harness for cc-unichat.")
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run cases against configs, judge, and write results.")
    run_p.add_argument("--configs", help="Comma-separated config names from evals/models.toml.")
    run_p.add_argument("--cases", help="Comma-separated case ids from evals/cases/.")
    run_p.add_argument("--repeat", type=int, default=1, help="Repetitions per (case, config).")
    run_p.add_argument("--jobs", type=int, default=MAX_JOBS, help=f"Parallel runs (max {MAX_JOBS}).")
    run_p.add_argument("--package", default=str(REPO_ROOT), help="Checkout containing cc_unichat to test.")
    run_p.add_argument("--judge", default="judge", help="Judge config name from evals/models.toml.")
    run_p.add_argument("--no-judge", action="store_true", help="Skip judging after runs complete.")
    run_p.add_argument("--against", help="Baseline results JSON (default: evals/results/baseline.json when present).")
    run_p.add_argument("--stamp", help="Override result timestamp label.")
    run_p.set_defaults(func=cmd_run)

    judge_p = sub.add_parser("judge", help="Judge or re-judge stored runs for a stamp.")
    judge_p.add_argument("stamp", help="Result stamp or path to results JSON / run directory.")
    judge_p.add_argument("--judge", default="judge", help="Judge config name from evals/models.toml.")
    judge_p.add_argument("--jobs", type=int, default=MAX_JOBS, help=f"Parallel judge calls (max {MAX_JOBS}).")
    judge_p.add_argument("--against", help="Baseline results JSON (default: evals/results/baseline.json when present).")
    judge_p.set_defaults(func=cmd_judge)

    drives_p = sub.add_parser("drives", help="Offline multi-wake drive harness utilities (no model or judge calls).")
    drives_sub = drives_p.add_subparsers(dest="drives_command", required=True)

    dv_p = drives_sub.add_parser(
        "validate", help="Validate offline drive cases, graphs, orders, and real provider configs."
    )
    dv_p.add_argument("--cases", help="Optional comma-separated drive case ids.")
    dv_p.add_argument("--configs", help="Optional comma-separated config names from evals/models.toml.")
    dv_p.add_argument(
        "--repeat",
        type=int,
        default=2,
        help="Matched repeats (1=order-a, 2=order-a then order-b; max 2).",
    )
    dv_p.add_argument("--models", help="Optional override path to models.toml.")
    dv_p.add_argument("--profiles", help="Optional override path to profiles.toml.")
    dv_p.set_defaults(func=cmd_drives_validate)

    dp_p = drives_sub.add_parser("plan", help="Emit the matched 4-arm offline comparison matrix.")
    dp_p.add_argument("--cases", help="Optional comma-separated drive case ids.")
    dp_p.add_argument("--configs", help="Optional comma-separated config names from evals/models.toml.")
    dp_p.add_argument(
        "--repeat",
        type=int,
        default=2,
        help="Matched repeats (1=order-a, 2=order-a then order-b; max 2).",
    )
    dp_p.add_argument("--models", help="Optional override path to models.toml.")
    dp_p.add_argument("--profiles", help="Optional override path to profiles.toml.")
    dp_p.add_argument(
        "--staged",
        action="store_true",
        help="Emit staged pilot plan (4 scripted gold, 4 unscored smoke, up to 16 order-a, up to 16 order-b).",
    )
    dp_p.set_defaults(func=cmd_drives_plan)

    dbud_p = drives_sub.add_parser(
        "budget",
        help="Simulate offline $1,250 ceiling and judge-limit admission for matched groups (no paid calls).",
    )
    dbud_p.add_argument("--estimates", help="Path to JSON file containing worst-case smoke/group estimates.")
    dbud_p.add_argument("--cases", help="Optional comma-separated drive case ids.")
    dbud_p.add_argument("--configs", help="Optional comma-separated config names from evals/models.toml.")
    dbud_p.add_argument("--models", help="Optional override path to models.toml.")
    dbud_p.add_argument("--profiles", help="Optional override path to profiles.toml.")
    dbud_p.add_argument(
        "--ceiling",
        type=float,
        default=1250.0,
        help="Hard dollar ceiling (default and max: 1250.0).",
    )
    dbud_p.set_defaults(func=cmd_drives_budget)

    ds_p = drives_sub.add_parser("score", help="Compute event-based judgment/scheduler/cost metrics for a trace JSON.")
    ds_p.add_argument("trace", help="Path to a serialized DriveTrace JSON file.")
    ds_p.set_defaults(func=cmd_drives_score)

    db_p = drives_sub.add_parser("blind", help="Write anonymized dual-judge packets and sealed key for trace JSONs.")
    db_p.add_argument("traces", nargs="+", help="Paths to trace JSON files or directories.")
    db_p.add_argument("--out", required=True, help="Output directory for anonymous packets and sealed key.")
    db_p.add_argument("--seed", default="drives-v1", help="Deterministic blinding seed.")
    db_p.set_defaults(func=cmd_drives_blind)

    dseams_p = drives_sub.add_parser("seams", help="List remaining runtime adapter seams before live execution.")
    dseams_p.set_defaults(func=cmd_drives_seams)

    dgaps_p = drives_sub.add_parser("gaps", help="Inspect runtime capabilities and verified integration gaps offline.")
    dgaps_p.set_defaults(func=cmd_drives_gaps)

    dgold_p = drives_sub.add_parser(
        "check-gold",
        help="Run scripted gold checks against the candidate runtime in disposable offline SQLite stores.",
    )
    dgold_p.add_argument("--cases", help="Optional comma-separated drive case ids.")
    dgold_p.add_argument("--order", default="order-a", choices=["order-a", "order-b"], help="Completion order.")
    dgold_p.add_argument(
        "--wave-mode",
        default="strict",
        choices=["strict", "running_first"],
        help="Wave completion matching mode against the real deterministic scheduler.",
    )
    dgold_p.set_defaults(func=cmd_drives_check_gold)

    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for the cc-unichat coordinator eval harness."""
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
