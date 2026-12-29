"""Pure-stdlib bounded indexed SQLite mode=ro reader for local and drive-scoped ccu show, spend and log."""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import time
import tomllib
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from datetime import time as clock_time
from decimal import Decimal, InvalidOperation, localcontext
from itertools import takewhile
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

META, BUDGET, JOB, BOX, HOLD_BOX = "lane-meta", "budget", "job", "box", "hold-box"
SPEND_BUCKET = 900
DECISIONS = frozenset(("Decision", "Approval", "PastQueue", "Raise"))
RANKS = {"0": "incident", "1": "priority", "2": "other", "meta": "meta"}
RED = frozenset({"failure", "error", "cancelled", "timed_out", "action_required", "startup_failure"})
BLOCK = re.compile(r"^(?:[#>|]|```|<|[-*+] |\d+\. |---+)")
COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
REF = re.compile(r"\{([^{}|\s]+)\|([^{}]+)\}")
MARKDOWN_LINK = re.compile(r"\[([^\]\n]+)\]\([^)\s]+\)")
RAISED = re.compile(r"Raise \$([\d,]+) today")
PR_FIELDS = ("url", "title", "state")


def user_dir() -> Path:
    return Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "unichat"


def merged(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    deep = {k: merged(base[k], v) for k, v in over.items() if isinstance(v, dict) and isinstance(base.get(k), dict)}
    return dict(base) | dict(over) | deep


def _repo_config(machine: Mapping[str, Any]) -> dict[str, Any]:
    state = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local/state")) / "cc-unichat/config.toml"
    try:
        repos = tomllib.loads(state.read_text()).get("repos") if state.is_file() else None
    except (OSError, tomllib.TOMLDecodeError):
        return {}
    if not isinstance(repos, Mapping):
        return {}
    name = machine["repo"] if "repo" in machine else (next(iter(repos)) if len(repos) == 1 else None)
    if not (isinstance(name, str) and isinstance(path := repos.get(name), str) and (clone := Path(path).expanduser()).is_dir()):
        return {}
    import subprocess

    try:
        shown = subprocess.run(
            ["git", "-C", str(clone), "show", "origin/HEAD^{commit}:.claude/unichat/config.toml"],
            capture_output=True, text=True, timeout=30,
        )
        repo = tomllib.loads(shown.stdout) if shown.returncode == 0 else {}
    except (OSError, subprocess.TimeoutExpired, tomllib.TOMLDecodeError):
        return {}
    return {k: v for k, v in repo.items() if k not in ("secrets", "webhook")}


def profiles() -> dict[str, Any]:
    base = tomllib.loads((Path(__file__).resolve().parent.parent / "cc_unichat/profiles.toml").read_text())
    if not (cfg := user_dir() / "config.toml").is_file():
        return merged(base, _repo_config({}))
    try:
        machine = tomllib.loads(cfg.read_text())
    except (OSError, tomllib.TOMLDecodeError):
        return base
    repo = _repo_config(machine)
    machine.pop("repo", None)
    return merged(merged(base, repo), machine)


def dec(v: Any) -> Any:
    if type(v) is dict:
        if len(v) == 1:
            match next(iter(v.items())):
                case ("~w", [list(u), d, bool(o)]):
                    return {"until": sorted(u), "deadline": d, "owner": o}
                case ("~s" | "~t", list(xs)):
                    return [dec(x) for x in xs]
                case ("~d", dict(m)):
                    return {k: dec(x) for k, x in m.items()}
        return {k: dec(x) for k, x in v.items()}
    return [dec(x) for x in v] if type(v) is list else v


def seq(id: str) -> int:
    return int(h) if (h := id.split("-")[1].split(".")[0] if "-" in id else "").isdigit() else 0


def lead_block(para: str) -> str:
    lines = para.splitlines()
    if lines[0].startswith(">"):
        return "\n".join(takewhile(lambda line: line.lstrip().startswith(">"), lines))
    return "\n".join([lines[0], *takewhile(lambda line: not BLOCK.match(line.lstrip()), lines[1:])])


def short_comment(text: str) -> str:
    clean = COMMENT.sub("", text).replace("\r\n", "\n").strip()
    paras = [p.strip() for p in re.split(r"\n[ \t]*\n+", clean) if p.strip()]
    if not paras:
        return ""
    head, titled = lead_block(paras[0]), paras[0].startswith("#") and "\n" not in paras[0] and len(paras) > 1
    if titled and not paras[1].startswith(("#", "|", "```", "<", "---")):
        return f"{head}\n\n{lead_block(paras[1])}"
    return head


def change_prs(d: Mapping[str, Any]) -> list[dict[str, Any]]:
    url = f"https://github.com/{d.get('home') or d['repo']}/pull/{d['number']}"
    row = {"url": url, "title": d.get("title", ""), "body": d.get("body", ""), "state": d.get("status", "open").upper()}
    return [row | {"comments": list(d.get("comments", ())), "lead": dict(d.get("lead", {})), "staging": d.get("staging", "")}]


def short_change(raw: Mapping[str, Any]) -> dict[str, Any]:
    prs = [{k: pr[k] for k in PR_FIELDS} for pr in raw.get("prs") or change_prs(raw)]
    notes = [short_comment(c) for c in raw.get("comments", ())]
    return dict(raw) | {"prs": prs, "comments": notes, "heard": len(raw.get("heard", ()))}


def _row(kind: str, data: str) -> tuple[str, dict[str, Any]]:
    d = dec(json.loads(data))
    if kind == "Change":
        d["prs"] = change_prs(d)
    return kind, d


def _has_drive(db: sqlite3.Connection) -> bool:
    return any(r[1] == "drive" for r in db.execute("pragma table_info(subjects)"))


def _indexed(db: sqlite3.Connection, index: str, sql: str, params: Sequence[Any] = ()) -> sqlite3.Cursor:
    try:
        return db.execute(sql.replace("from subjects ", f"from subjects indexed by {index} ", 1), params)
    except sqlite3.OperationalError:
        return db.execute(sql, params)


def _by_ids(
    db: sqlite3.Connection, ids: Iterable[str], out: dict[str, tuple[str, dict[str, Any]]], on: str = "", d: tuple[str, ...] = ()
) -> None:
    need = [i for i in dict.fromkeys(ids) if i and i not in out]
    for off in range(0, len(need), 400):
        chunk = need[off : off + 400]
        q = f"select id, kind, data from subjects where {on}id in ({','.join('?' * len(chunk))})"
        for sid, kind, data in db.execute(q, (*d, *chunk)):
            out[sid] = _row(kind, data)


def _open_rows(
    db: sqlite3.Connection, cols: str, extra: str = "", params: Sequence[Any] = (), on: str = "", d: tuple[str, ...] = ()
) -> sqlite3.Cursor:
    sql = f"select {cols} from subjects where {on}json_valid(data) and json_extract(data, '$.wait') is not null{extra}"
    return _indexed(db, "subjects_open", sql, (*d, *params))


def _open(
    db: sqlite3.Connection, kinds: Sequence[str] = (), on: str = "", d: tuple[str, ...] = ()
) -> dict[str, tuple[str, dict[str, Any]]]:
    tail = f" and kind in ({','.join('?' * len(kinds))})" if kinds else ""
    return {sid: _row(kind, data) for sid, kind, data in _open_rows(db, "id, kind, data", f"{tail} order by rowid", kinds, on, d)}


def default_budget(b: Mapping[str, Any]) -> dict[str, Any]:
    ceilings = {str(r): float(v) for r, v in b["ceilings"].items()}
    floats = {k: float(v) for k in ("drive", "meta_base") if (v := b.get(k)) is not None}
    return {"id": BUDGET, "ceilings": ceilings, "meta": b["meta"], "zone": b["zone"], **floats}


def _budget(db: sqlite3.Connection, prof: Mapping[str, Any] | None, on: str = "", d: tuple[str, ...] = ()) -> dict[str, Any]:
    row = db.execute(f"select data from subjects where {on}id = ?", (*d, BUDGET)).fetchone()
    return dec(json.loads(row[0])) if row is not None else default_budget((prof or profiles())["budget"])


def _dec_sum(vals: Iterable[Decimal]) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = 50
        return sum(vals, Decimal("0"))


def _pos_dec(v: Any) -> Decimal:
    return Decimal(str(float(v))) if isinstance(v, int | float) and not isinstance(v, bool) and math.isfinite(v) and v > 0 else Decimal("0")


def bounds(at: float, zone: str) -> tuple[float, float]:
    day = datetime.fromtimestamp(at, tz := ZoneInfo(zone)).date()
    return datetime.combine(day, clock_time(), tz).timestamp(), datetime.combine(day + timedelta(1), clock_time(), tz).timestamp()


def today(at: float, zone: str) -> str:
    return datetime.fromtimestamp(at, ZoneInfo(zone)).date().isoformat()


def clock_in(zone: str, ts: float, fmt: str = "%a %-I:%M %p %Z") -> str:
    return datetime.fromtimestamp(ts, ZoneInfo(zone)).strftime(fmt)


def role_host(role: str, run_host: str | None, roles: Mapping[str, Any]) -> str | None:
    return ("local" if run_host == "local" else BOX) if role == JOB else roles.get(role, {}).get("host")


def pick_model(model: str | None, tokens: Mapping[str, int] | None) -> str | None:
    if model:
        return model
    by: Counter[str] = Counter()
    for k, n in (tokens or {}).items():
        if m := k.partition("/")[0] if "/" in k else "":
            by[m] += n
    return max(by, key=by.__getitem__) if by else None


def _deps(t: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(d for d in t.get("after") or () if isinstance(d, str) and d))


def _load_deps(
    db: sqlite3.Connection,
    tasks: Iterable[Mapping[str, Any]],
    subs: dict[str, tuple[str, dict[str, Any]]],
    on: str = "",
    d: tuple[str, ...] = (),
) -> None:
    frontier = [dep for t in tasks for dep in _deps(t) if dep not in subs]
    while frontier:
        before = set(subs)
        _by_ids(db, frontier, subs, on, d)
        frontier = [
            dep
            for sid in subs.keys() - before
            if subs[sid][0] == "Task"
            for dep in _deps(subs[sid][1])
            if dep not in subs
        ]


def _failed_ancestor(subs: Mapping[str, tuple[str, dict[str, Any]]], task: Mapping[str, Any]) -> bool:
    seen, stack = {task["id"]}, list(_blockers(subs, task)[0])
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        if (entry := subs.get(cur)) and entry[0] == "Task":
            w, f = _blockers(subs, entry[1])
            if f:
                return True
            stack.extend(w)
    return False


def _dep_state(
    subs: Mapping[str, tuple[str, dict[str, Any]]], dep_id: str, *, always: bool = False, yield_for: str | None = None
) -> str:
    if (entry := subs.get(dep_id)) is None:
        return "missing"
    kind, s = entry
    if kind == "Task":
        if s.get("role") == "parent":
            return "invalid"
        is_open = s.get("wait") is not None
        if always:
            return "ready" if not is_open or _failed_ancestor(subs, s) else "waiting"
        ok = s.get("outcome") in ("ok", "advised") or (yield_for is not None and (s.get("needs") or {}).get("for") == yield_for)
        return "waiting" if is_open else "ready" if ok else (s.get("outcome") or "failed")
    if kind in DECISIONS:
        return "waiting" if s.get("wait") is not None else "ready" if s.get("answer") is not None and s.get("closed") is None else "withdrawn"
    return "missing"


def _blockers(subs: Mapping[str, tuple[str, dict[str, Any]]], task: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    w, f, always = [], [], set((task.get("needs") or {}).get("always_after") or ())
    for dep in _deps(task):
        if (st := _dep_state(subs, dep, always=dep in always, yield_for=task["id"])) != "ready":
            (w if st == "waiting" else f).append(dep)
    return w, f


def _blocked_by(
    subs: Mapping[str, tuple[str, dict[str, Any]]], task: Mapping[str, Any], running_about: frozenset[str]
) -> dict[str, str]:
    w, f = _blockers(subs, task)
    if not (w or f):
        return {}
    out: dict[str, str] = {}
    for dep in _deps(task):
        if dep in f:
            out[dep] = _dep_state(subs, dep)
        elif dep in w:
            kind, s = subs[dep]
            if kind in DECISIONS:
                out[dep] = "open"
            else:
                out[dep] = "running" if dep in running_about else "blocked" if any(_blockers(subs, s)) else "queued"
    return out


def dep_depths(ids: Iterable[str], parents: Callable[[str], Iterable[str]]) -> dict[str, int]:
    memo: dict[str, int] = {}

    def depth(tid: str, stack: frozenset[str] = frozenset()) -> int:
        if tid in memo:
            return memo[tid]
        if tid in stack:
            return 0
        nxt = stack | {tid}
        return memo.setdefault(tid, max((depth(d, nxt) + 1 for d in parents(tid)), default=0))

    return {tid: depth(tid) for tid in ids}


def _generations(subs: Mapping[str, tuple[str, dict[str, Any]]], tasks: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    return dep_depths(
        (t["id"] for t in tasks),
        lambda tid: (dep for dep in _deps(e[1]) if (d := subs.get(dep)) and d[0] == "Task")
        if (e := subs.get(tid)) and e[0] == "Task"
        else (),
    )


def _flat(doc: Mapping[str, Any]) -> str:
    parts = [doc.get("title") or ""]
    for b in doc.get("blocks") or ():
        match b.get("kind"):
            case "text" | "status":
                parts.append(b.get("text") or "")
            case "story":
                parts.extend((b.get("happened") or "", b.get("matters") or "", *(b.get("rulings") or ())))
            case "options":
                parts.extend(p for o in b.get("options") or () for p in (o.get("detail") or "", o.get("cost") or ""))
                if b.get("reason"):
                    parts.append(b["reason"])
            case "table":
                parts.extend(cell for row in b.get("rows") or () for cell in row)
            case "visual":
                parts.append(b.get("caption") or "")
    return "\n".join(MARKDOWN_LINK.sub(r"\1", REF.sub(r"\2", text)) for text in parts if text)


def _lane_of(subs: Mapping[str, tuple[str, dict[str, Any]]], sid: str) -> str | None:
    if (entry := subs.get(sid)) is None:
        return None
    kind, s = entry
    if kind == "Lane":
        return sid
    if kind == "Defect":
        return META
    if kind == "Run" and s.get("lane") is None and s.get("about"):
        return _lane_of(subs, s["about"])
    if kind == "Post" and s.get("about"):
        return _lane_of(subs, s["about"])
    return s.get("lane")


def _drive_lane(db: sqlite3.Connection, sid: str) -> str | None:
    if not sid:
        return None
    subs: dict[str, tuple[str, dict[str, Any]]] = {}
    _by_ids(db, (sid,), subs)
    if (entry := subs.get(sid)) is None:
        return None
    kind, s = entry
    if kind == "Lane":
        return sid
    if s.get("lane"):
        return s["lane"]
    if about := s.get("about"):
        _by_ids(db, (about,), subs)
        if (ae := subs.get(about)) is not None:
            return about if ae[0] == "Lane" else ae[1].get("lane")
    return None


def _answered_card(
    db: sqlite3.Connection,
    subs: Mapping[str, tuple[str, dict[str, Any]]],
    ask: Mapping[str, Any],
    on: str = "",
    d: tuple[str, ...] = (),
) -> dict[str, Any] | None:
    about = ask.get("about") or ""
    if not (entry := subs.get(about)) or entry[0] not in DECISIONS:
        return None
    card = entry[1]
    if ask.get("lane") is None or (card.get("answer") is not None and ask["words"].strip().casefold() == card["answer"].strip().casefold()):
        return card
    if ask.get("wait") is not None:
        return None
    aid = ask["id"]
    hit = db.execute(
        f"select 1 from subjects where {on}json_valid(data) and json_extract(data, '$.ask') is not null and json_extract(data, '$.ask') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1",
        (*d, aid),
    ).fetchone() or db.execute(
        f"select 1 from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1",
        (*d, aid),
    ).fetchone()
    return None if hit else card


def _ask_of(
    db: sqlite3.Connection,
    subs: Mapping[str, tuple[str, dict[str, Any]]],
    sid: str,
    on: str = "",
    d: tuple[str, ...] = (),
) -> str | None:
    if (entry := subs.get(sid)) is None:
        return None
    kind, s = entry
    if kind == "Ask":
        return sid
    if kind == "Run" and (ab := subs.get(s.get("about") or "")) and ab[0] == "Lane":
        found = [subs[aid][1] for aid in s.get("asks") or () if aid in subs and subs[aid][0] == "Ask"]
        real = [a for a in found if _answered_card(db, subs, a, on, d) is None] or found
        return real[0]["id"] if len(real) == 1 else None
    if about := s.get("about"):
        return _ask_of(db, subs, about, on, d)
    if (aid := s.get("ask")) and (ae := subs.get(aid)) and ae[0] == "Ask":
        return aid
    return None


def _ask_drive(subs: Mapping[str, tuple[str, dict[str, Any]]], works: set[str], aid: str | None) -> str | None:
    seen: set[str | None] = set()
    while aid not in seen and (e := subs.get(aid or "")) and e[0] == "Ask" and aid not in works:
        seen.add(aid)
        ask = e[1]
        aid = ask.get("parent") or (subs[ask["about"]][1].get("ask") if ask.get("about") in subs else None)
    return aid if (e := subs.get(aid or "")) and e[0] == "Ask" else None


def _rank(subs: Mapping[str, tuple[str, dict[str, Any]]], r: Mapping[str, Any]) -> str:
    lane = _lane_of(subs, r["id"])
    found = subs.get(lane or "")
    return str(found[1].get("rank", 2)) if found and found[0] == "Lane" else "0" if lane is None and r["role"] == "judge" else "2"


def _key_of(
    db: sqlite3.Connection,
    subs: Mapping[str, tuple[str, dict[str, Any]]],
    r: Mapping[str, Any],
    works: set[str],
    on: str = "",
    d: tuple[str, ...] = (),
) -> str:
    if (rk := _rank(subs, r)) != "2" or not works:
        return rk
    ids = r.get("asks") or () if (ab := subs.get(r.get("about") or "")) and ab[0] == "Lane" else (_ask_of(db, subs, r.get("about") or "", on, d),)
    found = {dr for aid in ids if (dr := _ask_drive(subs, works, aid))}
    return next(iter(found)) if len(found) == 1 else rk


def held_reason(ids: Iterable[str]) -> str:
    return "spend" if BUDGET in ids else "quota" if HOLD_BOX in ids else "slot"


def age(started: float | None, at: float) -> str:
    if started is None:
        return "starting"
    s = max(0, int(at - started))
    return f"{s}s" if s < 60 else f"{s // 60}m" if s < 3600 else f"{s // 3600}h{(s % 3600) // 60}m"


def section(name: str, rows: list[str], total: int | None = None, top: int | None = None) -> str:
    if not rows:
        return f"{name}: none"
    more = [f"  +{len(rows) - top} more"] if top is not None and len(rows) > top else []
    return "\n".join([f"{name} ({len(rows) if total is None else total}):", *rows[:top], *more])


def format_run(rid: str, role: str, lane: str | None, started: float | None, at: float, host: str | None, workspace: str | None) -> str:
    box = f"{host} ({workspace})" if host and workspace and workspace != host else host or workspace
    return f"  {rid}  {role}  {lane or '-'}  {age(started, at)}{f'  {box}' if box else ''}"


def _card_row(subs: Mapping[str, tuple[str, dict[str, Any]]], kind: str, d: Mapping[str, Any]) -> str:
    pr = kind in ("Approval", "PastQueue")
    cid = d["change"] if pr else d["id"]
    ch = subs[cid][1] if pr and cid in subs and subs[cid][0] == "Change" else None
    title = ((ch.get("title") if ch else None) or d.get("title") or (d.get("doc") or {}).get("title") or cid)[:60]
    return f"  {cid}  {'pr' if pr else 'decision'}  {d['lane']}  {title}"


def _hold_row(zone: str, h: Mapping[str, Any]) -> str:
    dl = (h.get("wait") or {}).get("deadline")
    return f"  {h['id']}  {h['why']}" + (f", frees {clock_in(zone, dl)}" if dl is not None else "")


def _run_fenced(subs: Mapping[str, tuple[str, dict[str, Any]]], r: Mapping[str, Any]) -> bool:
    e = subs.get(r.get("about") or "")
    return bool(e and e[0] == "Task" and seq(r["id"]) < (e[1].get("needs") or {}).get("fence_seq", 0))


def _runnable(subs: Mapping[str, tuple[str, dict[str, Any]]], t: Mapping[str, Any]) -> bool:
    w = t.get("wait")
    return w is not None and w.get("deadline") is None and t.get("role") != "parent" and not any(_blockers(subs, t))


def _teardowns(db: sqlite3.Connection, lane_id: str, on: str = "", d: tuple[str, ...] = ()) -> set[tuple[str, str]]:
    works = [
        dec(json.loads(data))
        for (data,) in db.execute(
            f"select data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Task' and json_extract(data, '$.needs.node') = 'work'",
            (*d, lane_id),
        )
    ]
    if not works:
        return set()
    wids = [w["id"] for w in works]
    ran: set[str] = set()
    for off in range(0, len(wids), 400):
        chunk = wids[off : off + 400]
        q = f"select json_extract(data, '$.about') from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') in ({','.join('?' * len(chunk))}) and kind = 'Run' and json_extract(data, '$.role') != 'judge' and (json_extract(data, '$.started') is not null or json_extract(data, '$.stream') is not null)"
        ran.update(r[0] for r in db.execute(q, (*d, *chunk)))
    return {(w["ask"], td) for w in works if w["id"] in ran and not (w.get("needs") or {}).get("dropped") and (td := (w.get("needs") or {}).get("teardown"))}


def _runs_today(
    db: sqlite3.Connection, start: float, on: str = "", d: tuple[str, ...] = (), *, end: float | None = None
) -> list[dict[str, Any]]:
    hi = " and json_extract(data, '$.finished') < ?" if end is not None else ""
    q_idx = (
        f"select rowid, data from subjects indexed by subjects_open where {on}json_valid(data) and json_extract(data, '$.wait') is not null and kind = 'Run' "
        f"union select rowid, data from subjects indexed by subjects_run_finished where {on}kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.finished') >= ?{hi} order by 1"
    )
    params = (*d, *d, start, *((end,) if end is not None else ()))
    try:
        rows = db.execute(q_idx, params)
    except sqlite3.OperationalError:
        q_raw = q_idx.replace(" indexed by subjects_open", "").replace(" indexed by subjects_run_finished", "")
        rows = db.execute(q_raw, params)
    return [dec(json.loads(data)) for _, data in rows]


def _spent_runs(runs: Sequence[Mapping[str, Any]], start: float, end: float) -> list[Mapping[str, Any]]:
    return [r for r in runs if (r.get("wait") is not None and r.get("held") is None) or (r.get("finished") is not None and start <= r["finished"] < end)]


def _hosts_of(runs: Sequence[Mapping[str, Any]], spent: Sequence[Mapping[str, Any]], start: float, end: float, roles: Mapping[str, Any]) -> dict[str, Any]:
    loc = [
        {"run": r["id"], "role": r["role"], "about": r["about"], "started": r.get("started"), "finished": r.get("finished")}
        for r in runs
        if role_host(r["role"], r.get("host"), roles) == "local" and r.get("started") is not None and r["started"] < end and (r.get("finished") or end) >= start
    ]
    rel = sum(1 for r in spent if r.get("finished") is not None and r.get("stream") and role_host(r["role"], r.get("host"), roles) in ("remote", BOX))
    return {"released": rel, "held": sorted(r["id"] for r in runs if r.get("wait") is not None and r.get("held") is not None), "local": loc}


def _hosts(db: sqlite3.Connection, at: float, prof: Mapping[str, Any], on: str = "", d: tuple[str, ...] = ()) -> dict[str, Any]:
    start, end = bounds(at, _budget(db, prof, on, d)["zone"])
    runs = _runs_today(db, start, on, d)
    return _hosts_of(runs, _spent_runs(runs, start, end), start, end, prof["role"])


def _live(db: sqlite3.Connection, at: float, prof: Mapping[str, Any], on: str = "", d: tuple[str, ...] = ()) -> str:
    zone, subs = _budget(db, prof, on, d)["zone"], _open(db, (), on, d)
    opened = list(subs.values())
    tasks = [s for k, s in opened if k == "Task"]
    open_asks = [s for k, s in opened if k == "Ask"]
    open_decs = [(k, s) for k, s in opened if k in DECISIONS]
    open_chgs = [s for k, s in opened if k == "Change"]
    open_runs = [s for k, s in opened if k == "Run"]
    open_lanes = sorted((s for k, s in opened if k == "Lane"), key=lambda x: x["id"])
    _load_deps(db, tasks, subs, on, d)
    need = [s["change"] for k, s in open_decs if k in ("Approval", "PastQueue")]
    need += [s["about"] for s in open_runs if s.get("lane") is None and s.get("about")]
    _by_ids(db, need, subs, on, d)
    running_about = frozenset(s["about"] for s in open_runs if s.get("held") is None and s["role"] != "judge")

    def ref(sid: str) -> str:
        return e[1]["change"] if (e := subs.get(sid)) and e[0] in ("Approval", "PastQueue") else sid

    lanes = []
    for ln in open_lanes:
        asks = [a for a in open_asks if a.get("lane") == ln["id"]]
        kids = [ref(s["id"]) for s in (*(dec_s for _, dec_s in open_decs), *open_chgs, *tasks) if s.get("lane") == ln["id"]]
        owner = any(dec_s.get("lane") == ln["id"] for _, dec_s in open_decs)
        on_ids = [*filter(None, [ln.get("run")]), *sorted((ln.get("wait") or {}).get("until") or ()), *(ref(i) for a in asks for i in sorted((a.get("wait") or {}).get("until") or ()))]
        on_ids = list(dict.fromkeys([*on_ids, *kids, *(("owner",) if owner else ())]))
        if on_ids:
            lanes.append(f"  {ln['id']}  waiting: {', '.join(on_ids[:5])}" + (f" (+{len(on_ids) - 5})" if len(on_ids) > 5 else ""))
    runs = [
        format_run(r["id"], r["role"], r.get("lane") or _lane_of(subs, r["id"]), r.get("started"), at, r.get("host"), r.get("workspace"))
        for r in sorted((r for r in open_runs if r.get("held") is None), key=lambda r: (r.get("started") or at, r["id"]))
    ]
    busy = {r["about"] for r in open_runs if r["role"] != "judge" and not _run_fenced(subs, r)}
    free = [t for t in tasks if t["id"] not in busy]
    _by_ids(db, (t["lane"] for t in free), subs, on, d)
    stopped = {lid for t in free if (e := subs.get(lid := t["lane"])) and e[0] == "Lane" and e[1].get("stopped") is not None}
    paused = {lid for t in free if (e := subs.get(lid := t["lane"])) and e[0] == "Lane" and e[1].get("paused") is not None}
    tds = {k for lid in stopped for k in _teardowns(db, lid, on, d)}
    waiting = [t for t in free if t["lane"] not in paused and (t["lane"] not in stopped or (t["ask"], (t.get("needs") or {}).get("item")) in tds) and _runnable(subs, t)]
    gens = _generations(subs, tasks)
    queued_tasks = sorted(waiting, key=lambda t: (t.get("rank", 2), t["lane"] == META, -t.get("priority", 0), -gens.get(t["id"], 0), seq(t["id"]), (t.get("needs") or {}).get("order", 0), t["id"]))
    held_runs = sorted(
        (r for r in open_runs if r.get("held") is not None),
        key=lambda r: (
            _rank(subs, r),
            _lane_of(subs, r["id"]) == META,
            *(
                (-t.get("priority", 0), -gens.get(t["id"], 0), seq(t["id"]), (t.get("needs") or {}).get("order", 0))
                if (te := subs.get(r["about"])) and te[0] == "Task" and (t := te[1])
                else (0, 0, seq(r["id"]), 0)
            ),
            r["id"],
        ),
    )
    queue = [f"  {t['id']}  {t['role']}  {t['lane']}  {(t.get('title') or t['brief'].strip().split('\n', 1)[0] or t['id'])[:60]}" for t in queued_tasks]
    queue += [f"  {r['id']}  {r['role']}  {r.get('lane') or _lane_of(subs, r['id']) or '-'}  held ({held_reason((r.get('wait') or {}).get('until') or ())}, {r['about']})" for r in held_runs]
    holds = [_hold_row(zone, s) for s in sorted((s for k, s in opened if k == "Hold"), key=lambda h: h["id"]) if (s.get("wait") or {}).get("deadline")]
    blocked = [
        f"  {t['id']}  {t['role']}  {t['lane']}  blocked by {', '.join(f'{k} ({v})' for k, v in blk.items())}"
        for t in sorted(tasks, key=lambda t: (seq(t["id"]), t["id"]))
        if (blk := _blocked_by(subs, t, running_about))
    ]
    cards = [_card_row(subs, k, dec_s) for k, dec_s in sorted(open_decs, key=lambda kd: (kd[1]["lane"], kd[1]["id"]))]
    parts = (("Lanes", lanes), ("Running", runs), ("Queued", queue), *(("Holds", holds),) * bool(holds), *(("Blocked", blocked),) * bool(blocked), ("Open cards", cards))
    return "\n".join(section(name, rows) for name, rows in parts)


def _attention(db: sqlite3.Connection, prof: Mapping[str, Any], top: int = 10, on: str = "", d: tuple[str, ...] = ()) -> str:
    zone, subs = _budget(db, prof, on, d)["zone"], _open(db, (), on, d)
    opened = list(subs.values())
    open_tasks = [s for k, s in opened if k == "Task"]
    _load_deps(db, open_tasks, subs, on, d)
    _by_ids(db, (s["change"] for k, s in opened if k in ("Approval", "PastQueue")), subs, on, d)
    runs = [s for k, s in opened if k == "Run" and s["role"] != "judge"]
    held = Counter(held_reason((r.get("wait") or {}).get("until") or ()) for r in runs if r.get("held") is not None)
    stops = sorted((why, n) for why, n in held.items() if why != "slot")
    tasks = [t for t in open_tasks if t["id"] not in {r["about"] for r in runs}]
    stuck = sorted(((t, f) for t in tasks if (f := _blockers(subs, t)[1])), key=lambda tf: (seq(tf[0]["id"]), tf[0]["id"]))
    ready = sum(_runnable(subs, t) for t in tasks)
    pauses = sorted((s for k, s in opened if k == "Hold"), key=lambda h: h["id"])
    red = sorted((s for k, s in opened if k == "Change" and RED & set((s.get("checks") or {}).values())), key=lambda c: c["id"])
    cards = [_card_row(subs, k, dec_s) for k, dec_s in sorted(((k, s) for k, s in opened if k in DECISIONS), key=lambda kd: (kd[1]["lane"], kd[1]["id"]))]
    holds = [_hold_row(zone, h) for h in pauses] + [f"  {n} run{'s' * (n > 1)} held for {why}" for why, n in stops]
    blocked = [f"  {t['id']}  {t['role']}  {t['lane']}  blocked by {', '.join(f'{dep} ({_dep_state(subs, dep)})' for dep in f)}" for t, f in stuck]
    faults = [f"  {c['id']}  {c['lane']}  red: {', '.join(n for n, v in (c.get('checks') or {}).items() if v in RED)}" for c in red]
    parts = (("Waiting on you", cards, None), ("Holds", holds, len(pauses) + sum(n for _, n in stops)), ("Blocked", blocked, None), ("Faults", faults, None))
    quiet = f"{len(runs) - held.total()} running, {ready + held['slot']} ready to start, {len(tasks) - ready - len(stuck)} waiting on other work, {sum(k == 'Lane' for k, _ in opened)} open lanes"
    return "\n".join([*(section(n, r, t, top) for n, r, t in parts), f"Quiet: {quiet}; `ccu show --all` lists every row."])


def _open_ask_tasks(
    db: sqlite3.Connection, lane: str | None, ids: Sequence[str], on: str = "", d: tuple[str, ...] = ()
) -> list[dict[str, Any]]:
    if lane is None or not ids:
        return []
    out: list[dict[str, Any]] = []
    for off in range(0, len(ids), 400):
        chunk = ids[off : off + 400]
        extra = f" and kind = 'Task' and json_extract(data, '$.lane') = ? and json_extract(data, '$.ask') in ({','.join('?' * len(chunk))})"
        for (raw,) in _open_rows(db, "data", extra, (lane, *chunk), on, d):
            if ((t := dec(json.loads(raw))).get("wait") or {}).get("deadline") is None and t.get("role") != "parent":
                out.append(t)
    return sorted(out, key=lambda t: (seq(t["id"]), t["id"]))


def _pub_post(pid: str, raw: str) -> dict[str, Any] | None:
    p = dec(json.loads(raw))
    return p if p.get("ref") and not (p.get("returned") or p.get("draft") or p.get("gone") or pid.endswith(".thread")) else None


def _last_post(
    db: sqlite3.Connection, aid: str, targets: Sequence[str], on: str = "", d: tuple[str, ...] = ()
) -> dict[str, Any] | None:
    best_rowid, best = 0, None
    q_about = f"select rowid, id, data from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Post' and rowid > ? order by rowid desc"
    for tid in targets:
        for rid, pid, raw in db.execute(q_about, (*d, tid, best_rowid)):
            if (p := _pub_post(pid, raw)) is not None:
                best_rowid, best = rid, p
                break
    n_after = db.execute(f"select count(*) from (select 1 from subjects where {on}kind = 'Post' and rowid > ? limit 256)", (*d, best_rowid)).fetchone()[0]
    if not n_after:
        return best
    if n_after < 256:
        for _, pid, raw in db.execute(f"select rowid, id, data from subjects where {on}kind = 'Post' and rowid > ? order by rowid desc", (*d, best_rowid)):
            if (p := _pub_post(pid, raw)) is None:
                continue
            ab = db.execute(f"select kind, case when json_valid(data) then json_extract(data, '$.ask') end from subjects where {on}id = ?", (*d, p["about"])).fetchone()
            if ab is not None and ab[0] not in DECISIONS and ab[1] == aid:
                return p
        return best
    p_on, s_on = ("p.drive = ? and ", "s.drive = ? and ") if d else ("", "")
    q_join = (
        f"select p.rowid, p.id, p.data from subjects s cross join subjects p "
        f"on {p_on}json_valid(p.data) and json_extract(p.data, '$.about') is not null and json_extract(p.data, '$.about') = '' || s.id and p.kind = 'Post' "
        f"where {s_on}json_valid(s.data) and json_extract(s.data, '$.ask') is not null and json_extract(s.data, '$.ask') = ? "
        f"and s.kind not in ('Decision','Approval','PastQueue','Raise') and p.rowid > ? order by p.rowid desc"
    )
    for _, pid, raw in db.execute(q_join, (*d, *d, aid, best_rowid)):
        if (p := _pub_post(pid, raw)) is not None:
            return p
    return best


def _ask_facts(
    db: sqlite3.Connection, ask: Mapping[str, Any], zone: str, on: str = "", d: tuple[str, ...] = ()
) -> dict[str, Any]:
    aid, src = ask["id"], ask["source"]
    if src != aid and db.execute(f"select 1 from subjects where {on}id = ?", (*d, src)).fetchone() is not None:
        return {}
    children = db.execute(
        f"select id, json_extract(data, '$.wait') is not null from subjects "
        f"where {on}kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null and json_extract(data, '$.parent') = ?",
        (*d, aid),
    ).fetchall()
    live = _open_ask_tasks(db, ask.get("lane"), [aid, *(cid for cid, op in children if op)], on, d)
    rows = []
    if live:
        subs: dict[str, tuple[str, dict[str, Any]]] = {t["id"]: ("Task", t) for t in live}
        _load_deps(db, live, subs, on, d)
        open_runs = _open(db, ("Run",), on, d)
        runs_by = {s["about"]: s for _, s in open_runs.values() if s["role"] != "judge"}
        running_about = frozenset(s["about"] for _, s in open_runs.values() if s.get("held") is None and s["role"] != "judge")
        for t in live:
            r = runs_by.get(t["id"])
            blk = _blocked_by(subs, t, running_about) if r is None else {}
            idle = "blocked" if blk else "held" if HOLD_BOX in ((t.get("wait") or {}).get("until") or ()) else "queued"
            st = ("held" if r.get("held") is not None else "running") if r else idle
            row: dict[str, Any] = {"task": t["id"], "role": t["role"], "title": t.get("title") or t["brief"][:160], "status": st}
            row |= {"blocked_by": blk} if blk else {}
            if r is not None:
                row |= {"run": r["id"]} | ({"host": r["host"]} if r.get("host") else {}) | ({"progress": r["progress"]} if r.get("progress") else {})
                row |= {k: clock_in(zone, v) for k in ("started", "stepped") if (v := r.get(k)) is not None}
            if isinstance(eta := (t.get("needs") or {}).get("eta"), int | float) and not isinstance(eta, bool):
                row["lands"] = clock_in(zone, float(eta))
            rows.append(row)
    last = None
    if (p := _last_post(db, aid, [aid, *(cid for cid, _ in children)], on, d)) is not None:
        last = {"post": p["id"], "at": clock_in(zone, p["at"]), "summary": _flat(p["doc"])[:200]}
        if p.get("lands") is not None:
            last["lands"] = clock_in(zone, p["lands"])
    return {"running": rows, "last_told": last}


def _lane_box(db: sqlite3.Connection, lane_id: str, on: str = "", d: tuple[str, ...] = ()) -> dict[str, str]:
    q = f"select data from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Ask' and json_extract(data, '$.mail') is not null"
    asks = [dec(json.loads(raw)) for (raw,) in db.execute(q, (*d, lane_id))]
    drv = max(asks, key=lambda a: (a.get("wait") is not None, seq(a["id"])), default=None)
    return {"mail": drv["mail"], "operator": drv.get("operator") or "operator"} if drv and drv.get("mail") else {}


def _archived_citation(db: sqlite3.Connection, drive: str, target: str) -> dict[str, Any] | None:
    row = db.execute(
        "select s.drive, s.kind, s.data from refs r "
        "join state st on st.key = 'inert' "
        "join subjects s on s.drive = st.drive and s.id = r.target "
        "where r.kind = 'archive' and r.drive = ? and r.target = ? order by st.drive limit 1",
        (drive, target),
    ).fetchone()
    return None if row is None else _row(row[1], row[2])[1] | {"archived": True, "archive": row[0], "inert": True}


def read_show(
    db: sqlite3.Connection,
    subject: str,
    data: Mapping[str, Any],
    at: float,
    prof: Mapping[str, Any] | None,
    on: str = "",
    d: tuple[str, ...] = (),
) -> dict[str, Any]:
    if data.get("list"):
        if not subject:
            rows = db.execute(f"select id, kind, json_extract(data, '$.wait') is not null from subjects where {on}kind = 'Lane' order by rowid", d)
            return {sid: f"{kind} {'open' if op else 'closed'}" for sid, kind, op in rows}
        q = (
            f"select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where {on}json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? "
            f"union select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where {on}json_valid(data) and json_extract(data, '$.ask') is not null and json_extract(data, '$.ask') = ? "
            f"union select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? order by 1"
        )
        return {sid: f"{kind} {'open' if op else 'closed'}" for _, sid, kind, op in db.execute(q, (*d, subject, *d, subject, *d, subject))}
    if subject:
        row = db.execute(f"select kind, data from subjects where {on}id = ?", (*d, subject)).fetchone()
        if row is None:
            found = _archived_citation(db, d[0], subject) if d else None
            return found if found is not None else {"unknown": subject}
        kind, found = _row(row[0], row[1])
        if kind == "Task":
            runs = [
                r[0]
                for r in db.execute(
                    f"select id from subjects where {on}json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Run' and json_extract(data, '$.role') != 'judge' order by rowid",
                    (*d, subject),
                )
            ]
            subs = {subject: (kind, found)}
            _load_deps(db, (found,), subs, on, d)
            gen = _generations(subs, (found,))[subject] if found.get("after") else 0
            blk = {}
            if found.get("wait") is not None:
                open_runs = _open(db, ("Run",), on, d)
                ra = frozenset(s["about"] for _, s in open_runs.values() if s.get("held") is None and s["role"] != "judge")
                blk = _blocked_by(subs, found, ra)
            return found | {"runs": runs, "generation": gen} | ({"blocked_by": blk} if blk else {})
        if kind == "Change" and not data.get("json"):
            return short_change(found)
        if kind == "Ask":
            return found | _ask_facts(db, found, _budget(db, prof or profiles(), on, d)["zone"], on, d)
        if kind == "Lane":
            return found | _lane_box(db, subject, on, d)
        return found
    prof = prof or profiles()
    if data.get("json"):
        return _hosts(db, at, prof, on, d)
    return {"text": _live(db, at, prof, on, d) if data.get("full") else _attention(db, prof, 10, on, d)}


def _spend_agg_ok(db: sqlite3.Connection, d: tuple[str, ...]) -> bool:
    if not d:
        return False
    try:
        return (
            db.execute(
                "select 1 from spend_agg a join state s on s.drive = a.drive and s.key = 'seq' "
                "where a.drive = ? and a.seq = cast(s.value as integer)",
                d,
            ).fetchone()
            is not None
        )
    except sqlite3.OperationalError:
        return False


def _local_runs(
    db: sqlite3.Connection,
    open_rows: Sequence[tuple[int, dict[str, Any]]],
    start: float,
    end: float,
    roles: Mapping[str, Any],
    on: str,
    d: tuple[str, ...],
) -> list[dict[str, Any]]:
    by_rid: dict[int, dict[str, Any]] = {}
    for rowid, r in open_rows:
        if role_host(r["role"], r.get("host"), roles) == "local" and r.get("started") is not None and r["started"] < end and (r.get("finished") or end) >= start:
            by_rid[rowid] = r
    local_roles = {k for k, cfg in roles.items() if isinstance(cfg, Mapping) and cfg.get("host") == "local"}
    if local_roles <= {"owner", "side", "operator", "find", "research", "review"}:
        q = (
            f"select rowid, data from subjects where {on}kind = 'Run' and json_valid(data) "
            "and json_extract(data, '$.finished') is not null and json_extract(data, '$.started') is not null "
            "and (json_extract(data, '$.host') = 'local' or json_extract(data, '$.role') in ('owner', 'side', 'operator', 'find', 'research', 'review')) "
            "and json_extract(data, '$.finished') >= ? and json_extract(data, '$.started') < ? order by rowid"
        )
        rows = _indexed(db, "subjects_run_local", q, (*d, start, end))
    else:
        q = (
            f"select rowid, data from subjects where {on}kind = 'Run' and json_valid(data) "
            "and json_extract(data, '$.finished') is not null and json_extract(data, '$.started') is not null "
            "and json_extract(data, '$.finished') >= ? and json_extract(data, '$.started') < ? order by rowid"
        )
        rows = _indexed(db, "subjects_run_finished", q, (*d, start, end))
    for rowid, raw in rows:
        if rowid not in by_rid:
            r = dec(json.loads(raw))
            if role_host(r["role"], r.get("host"), roles) == "local" and r.get("started") is not None and r["started"] < end and (r.get("finished") or end) >= start:
                by_rid[rowid] = r
    return [
        {"run": r["id"], "role": r["role"], "about": r["about"], "started": r.get("started"), "finished": r.get("finished")}
        for _, r in sorted(by_rid.items())
    ]


def read_spend(
    db: sqlite3.Connection,
    at: float,
    prof: Mapping[str, Any] | None,
    *,
    subject: str = "",
    brief: bool = False,
    on: str = "",
    d: tuple[str, ...] = (),
) -> dict[str, Any]:
    plan = _budget(db, prof, on, d)
    zone = plan["zone"]
    start, end = bounds(at, zone)
    b0, b1 = math.floor(start) // SPEND_BUCKET, math.floor(end) // SPEND_BUCKET
    use_agg = bool(d) and start == b0 * SPEND_BUCKET and end == b1 * SPEND_BUCKET and _spend_agg_ok(db, d)
    open_rows: list[tuple[int, dict[str, Any]]] = []
    roll_rows: list[tuple[str, str, str, str, str]] = []
    all_runs: list[dict[str, Any]] = []
    if use_agg:
        open_rows = [(int(rid), dec(json.loads(raw))) for rid, raw in _open_rows(db, "rowid, data", " and kind = 'Run' order by rowid", (), on, d)]
        runs: list[Mapping[str, Any]] = [
            r for _, r in open_rows if r.get("held") is None and (r.get("finished") is None or start <= r["finished"] < end)
        ]
        try:
            roll_rows = db.execute(
                "select lane, role, model, scope, dollars from spend_roll where drive = ? and bucket >= ? and bucket < ?",
                (d[0], b0, b1),
            ).fetchall()
        except sqlite3.OperationalError:
            use_agg = False
    if not use_agg:
        all_runs = _runs_today(db, start, on, d, end=end if subject else None)
        runs = _spent_runs(all_runs, start, end)
        roll_rows = []
    subs: dict[str, tuple[str, dict[str, Any]]] = {r["id"]: ("Run", r) for r in runs}
    need: set[str] = {META, *(k for k in plan["ceilings"] if k not in RANKS), *([subject] if subject else ())}
    for r in runs:
        need.update(x for x in (r.get("lane"), r.get("about"), *(r.get("asks") or ())) if x)
    for lane_ref, _, _, scope, _ in roll_rows:
        if lane_ref:
            need.add(lane_ref[1:] if lane_ref.startswith("?") else lane_ref)
        if scope.startswith("L:"):
            need.update(x for x in json.loads(scope[2:]) if isinstance(x, str) and x)
        elif len(scope) > 2:
            need.add(scope[2:])
    while need:
        before = set(subs)
        _by_ids(db, need, subs, on, d)
        need = {
            x
            for sid in subs.keys() - before
            for x in (subs[sid][1].get("lane"), subs[sid][1].get("about"), subs[sid][1].get("ask"), subs[sid][1].get("parent"))
            if x and x not in subs
        }
    if subject and (subject not in subs or subs[subject][0] != "Ask"):
        return {"unknown": subject}
    wq = f"select 1 from subjects where {on}kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work' and json_extract(data, '$.ask') = ? limit 1"
    works = {sid for sid, (k, _) in subs.items() if k == "Ask" and _indexed(db, "subjects_work", wq, (*d, sid)).fetchone()}
    by_key_d: dict[str, list[Decimal]] = defaultdict(list)
    by_d: dict[str, dict[str, list[Decimal]]] = {k: defaultdict(list) for k in ("lane", "role", "model", "class", "ask")}
    total_parts: list[Decimal] = []
    kinds: dict[str, int] = defaultdict(int)
    ans_cache: dict[str, bool] = {}

    def is_ans_card(ask: Mapping[str, Any]) -> bool:
        aid = ask["id"]
        if (hit := ans_cache.get(aid)) is None:
            hit = ans_cache[aid] = _answered_card(db, subs, ask, on, d) is not None
        return hit

    for lane_ref, role, model, scope, raw_usd in roll_rows:
        try:
            usd = Decimal(raw_usd)
        except InvalidOperation:
            continue
        if usd <= 0:
            continue
        total_parts.append(usd)
        lane = _lane_of(subs, lane_ref[1:]) if lane_ref.startswith("?") else (lane_ref or None)
        found_ln = subs.get(lane or "")
        rk = str(found_ln[1].get("rank", 2)) if found_ln and found_ln[0] == "Lane" else "0" if lane is None and role == "judge" else "2"
        if scope.startswith("L:"):
            asks = json.loads(scope[2:])
            found_a = [subs[aid][1] for aid in asks if aid in subs and subs[aid][0] == "Ask"]
            real_a = [a for a in found_a if not is_ans_card(a)] or found_a
            ask_id = real_a[0]["id"] if len(real_a) == 1 else None
            if rk != "2" or not works:
                key = rk
            else:
                drv_ids = {dr for aid in asks if (dr := _ask_drive(subs, works, aid))}
                key = next(iter(drv_ids)) if len(drv_ids) == 1 else rk
        else:
            aid = scope[2:] or None
            ask_id = aid if aid and aid in subs and subs[aid][0] == "Ask" else None
            key = rk if rk != "2" or not works else (_ask_drive(subs, works, ask_id) or rk)
        by_key_d[key].append(usd)
        if lane == META:
            by_key_d["meta"].append(usd)
        cols = {"lane": lane, "role": role, "model": model or None, "class": "meta" if lane == META else "product", "ask": ask_id}
        for k, v in cols.items():
            by_d[k][v or "unknown"].append(usd)
    for r in runs:
        if usd := _pos_dec(r.get("dollars", 0.0)):
            total_parts.append(usd)
            lane = _lane_of(subs, r["id"])
            for k in (_key_of(db, subs, r, works, on, d), *(("meta",) if lane == META else ())):
                by_key_d[k].append(usd)
            cols = {"lane": lane, "role": r["role"], "model": pick_model(r.get("model"), r.get("tokens")), "class": "meta" if lane == META else "product", "ask": _ask_of(db, subs, r["id"], on, d)}
            for k, v in cols.items():
                by_d[k][v or "unknown"].append(usd)
        for key, count in (r.get("tokens") or {}).items():
            kinds[key.rpartition("/")[2]] += count
    by_key = {k: float(_dec_sum(vs)) for k, vs in by_key_d.items()}
    by = {dim: {k: float(_dec_sum(vs)) for k, vs in m.items()} for dim, m in by_d.items()}
    total = float(_dec_sum(total_parts))
    day, adds = today(at, zone), defaultdict(float)
    rq = f"select data from subjects where {on}kind = 'Raise' and json_valid(data) and json_extract(data, '$.day') = ?"
    for (raw,) in _indexed(db, "subjects_raise_day", rq, (*d, day)):
        r = dec(json.loads(raw))
        if r.get("day") == day and (m := RAISED.fullmatch(r.get("answer") or "")):
            adds[r["key"]] += r["amount"] if r["answer"] == r["label"] else float(m[1].replace(",", ""))
    has_meta = not plan.get("scoped") or (META in subs and subs[META][0] == "Lane")
    mr = str(subs[META][1].get("rank", 2)) if META in subs and subs[META][0] == "Lane" else "2"

    def ceiling(k: str) -> float:
        if k == "meta":
            if not has_meta:
                return 0.0
            base = plan["meta"] * ceiling(mr) if plan.get("meta_base") is None else plan["meta_base"]
        else:
            base = plan["ceilings"].get(k, plan["ceilings"]["2"] if k in RANKS or plan.get("drive") is None else plan["drive"])
        return max(0.0, base + adds.get(k, 0.0))

    def dname(k: str) -> str:
        a = subs[k][1]
        return (a.get("title") or a["words"]).strip().split("\n", 1)[0]

    if subject:
        return {"drive": subject, "name": dname(subject), "day": day, "dollars": by_key.get(subject, 0.0), "ceiling": ceiling(subject)}

    mq = f"select count(*) from subjects where {on}kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged' and json_extract(data, '$.active') >= ? and json_extract(data, '$.active') < ?"
    merged = _indexed(db, "subjects_merged", mq, (*d, start, end)).fetchone()[0]
    pq = f"select count(distinct json_extract(data, '$.about')) from subjects where {on}kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1 and json_extract(data, '$.at') >= ? and json_extract(data, '$.at') < ?"
    answered = _indexed(db, "subjects_done_post", pq, (*d, start, end)).fetchone()[0]
    product, meta = by["class"].get("product", 0.0), by["class"].get("meta", 0.0)
    meta_key = ("meta",) if has_meta else ()
    caps = {
        RANKS[k] if k in RANKS else f"drive {dname(k)} ({k})": [by_key.get(k, 0.0), ceiling(k)]
        for k in (*plan["ceilings"], *sorted((k for k in by_key if k not in RANKS), key=seq), *meta_key)
    }
    out: dict[str, Any] = {"day": day, "dollars": total, "by": by}
    out |= {"ceilings": caps, "per_merged_change": product / merged if merged else None, "per_answered_ask": product / answered if answered else None}
    out |= {"meta_share": meta / total if total else 0.0}
    if brief:
        return out
    roles = (prof or profiles())["role"]
    if use_agg:
        released = sum(
            1 for r in runs if r.get("finished") is not None and r.get("stream") and role_host(r["role"], r.get("host"), roles) in ("remote", BOX)
        )
        for mk, k, cnt in db.execute(
            "select kind, k, count from spend_meta where drive = ? and bucket >= ? and bucket < ?",
            (d[0], b0, b1),
        ):
            if mk == "t":
                kinds[k] += int(cnt)
            elif mk == "r":
                r_role, _, r_host = k.partition("\x00")
                if role_host(r_role, r_host or None, roles) in ("remote", BOX):
                    released += int(cnt)
        held = sorted(r["id"] for _, r in open_rows if r.get("held") is not None)
        return out | {"tokens": dict(kinds), "released": released, "held": held, "local": _local_runs(db, open_rows, start, end, roles, on, d)}
    return out | {"tokens": dict(kinds), **_hosts_of(all_runs, runs, start, end, roles)}


def read_log(
    db: sqlite3.Connection, subject: str, data: Mapping[str, Any], saved_seq: int, on: str = "", d: tuple[str, ...] = ()
) -> dict[str, Any]:
    clauses = [("kind = ?", data.get("of", "")), ("subject = ?", subject)]
    where, terms = " and ".join(c for c, v in clauses if v) or "1", tuple(v for _, v in clauses if v)
    after, before, limit = data.get("after", 0), data.get("before") or saved_seq + 1, data.get("limit", 50)
    if not (text := data.get("text", "")):
        q = f"select seq, at, kind, subject, data from events where {on}seq > ? and seq < ? and ({where}) order by seq desc limit ?"
        rows = db.execute(q, (*d, after, before, *terms, limit)).fetchall()
        return {"events": [{"seq": s, "at": a, "kind": k, "subject": sub, "data": json.loads(raw)} for s, a, k, sub, raw in reversed(rows)]}
    dr = d[0] if d else (data.get("drive") or _drive_lane(db, data.get("run") or ""))
    if not dr:
        return {"refused": "a text search reads one drive's events: name it with --drive, or search from its run"}
    if len(text) < 3:
        return {"refused": "a text search needs at least 3 characters"}
    ev_drive = "events.drive = ? and " if d else ""
    wm = db.execute("select value from state where drive = ? and key = 'search.below'", d).fetchone() if d else None
    below = json.loads(wm[0]) if wm else 0
    q = f"select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where search match ? and {ev_drive}search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc limit ?"
    match = f'drive : "\x1f{dr.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
    if below > 1:
        hi_after = max(after, below - 1)
        rows = db.execute(q, (match, *d, hi_after, before, *terms, limit)).fetchall() if hi_after + 1 < before else []
        if (rem := limit - len(rows)) > 0 and after + 1 < (cut := min(before, below)):
            tq = f"select seq, at, kind, subject, data from events where {on}seq > ? and seq < ? and ({where}) and instr(data, ?) > 0 order by seq desc limit ?"
            rows += db.execute(tq, (*d, after, cut, *terms, text, rem)).fetchall()
    else:
        rows = db.execute(q, (match, *d, after, before, *terms, limit)).fetchall()
    return {"events": [{"seq": s, "at": a, "kind": k, "subject": sub, "data": json.loads(raw)} for s, a, k, sub, raw in reversed(rows)]}


@contextmanager
def _snapshot(db: sqlite3.Connection, on: str = "", d: tuple[str, ...] = ()) -> Any:
    db.execute("begin deferred")
    try:
        row = db.execute(f"select value from state where {on}key = 'seq'", d).fetchone()
        if row is not None:
            saved_seq = json.loads(row[0])
        elif d:
            raise RuntimeError(f"unknown drive {d[0]}")
        elif db.execute("select 1 from events limit 1").fetchone() is not None:
            raise RuntimeError("saved state is not ready yet; try again shortly")
        else:
            saved_seq = 0
        yield saved_seq
    finally:
        if db.in_transaction:
            db.execute("rollback")


now_fn = time.time


def _caller_refused(
    db: sqlite3.Connection, data: Mapping[str, Any], prof: Mapping[str, Any], local: bool, on: str, d: tuple[str, ...]
) -> str | None:
    if not local or not (rid := data.get("run")):
        return None
    row = db.execute(f"select kind, data from subjects where {on}id = ?", (*d, rid)).fetchone()
    if row is not None and row[0] == "Run" and role_host((r := dec(json.loads(row[1])))["role"], r.get("host"), prof["role"]) == "remote":
        return f"{rid} is a remote run and must call the daemon over the tailnet"
    return None


def _resolve_drive(
    db: sqlite3.Connection, explicit: str | None, run_id: object, local: bool, prof: Mapping[str, Any] | None = None
) -> tuple[str | None, str | None, Mapping[str, Any] | None]:
    rid = run_id if isinstance(run_id, str) and run_id else None
    rows = db.execute("select drive, data from subjects where id = ? and kind = 'Run'", (rid,)).fetchall() if rid else []
    if explicit:
        if len(rows) > 1:
            return None, f"ambiguous drive for run {rid}", prof
        if rows and rows[0][0] != explicit:
            return None, f"run {rid} belongs to {rows[0][0]}, not {explicit}", prof
        return explicit, None, prof
    if not rid:
        return None, "drive id is required", prof
    if not rows:
        return None, f"unknown run {rid}; drive id is required", prof
    if len(rows) > 1:
        return None, f"ambiguous drive for run {rid}", prof
    owned_drive, raw_s = rows[0]
    raw = dec(json.loads(raw_s))
    if raw.get("wait") is None:
        return None, f"run {rid} is closed; drive id is required", prof
    if local:
        prof = prof or profiles()
        if role_host(raw["role"], raw.get("host"), prof["role"]) == "remote":
            return None, f"{rid} is a remote run and must call the daemon over the tailnet", prof
    return owned_drive, None, prof


def read_db(
    db: sqlite3.Connection, kind: str, subject: str, data: Mapping[str, Any], *,
    now: float | None = None, local: bool = True, drive: str | None = None, prof: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    at = now_fn() if now is None else now
    try:
        if _has_drive(db):
            top = drive if isinstance(drive, str) and drive else None
            data_dr = data.get("drive") if isinstance(data.get("drive"), str) and data.get("drive") else None
            if top and data_dr and top != data_dr:
                return {"refused": f"conflicting drive {top} vs {data_dr}"}
            dr, why, prof = _resolve_drive(db, top or data_dr, data.get("run"), local, prof)
            if why is not None:
                return {"refused": why}
            assert dr is not None
            on, d = "drive = ? and ", (dr,)
        else:
            on, d = "", ()
        with _snapshot(db, on, d) as saved_seq:
            need_prof = (local and data.get("run")) or (kind == "show" and not data.get("list")) or (kind == "spend" and not subject and not data.get("brief"))
            if prof is None and need_prof:
                prof = profiles()
            if prof is not None and (why := _caller_refused(db, data, prof, local, on, d)):
                return {"refused": why}
            if kind == "log":
                return read_log(db, subject, data, saved_seq, on, d)
            if kind == "spend":
                return read_spend(db, at, prof, subject=subject, brief=bool(data.get("brief")), on=on, d=d)
            return read_show(db, subject, data, at, prof, on, d)
    except RuntimeError as error:
        return {"refused": str(error)}


def _open_ro(path: Path) -> sqlite3.Connection:
    escaped = os.path.realpath(path).replace("%", "%25").replace("?", "%3F").replace("#", "%23")
    uri = f"file://{escaped}?mode=ro" if escaped.startswith("/") else f"file:{escaped}?mode=ro"
    return sqlite3.connect(uri, uri=True, isolation_level=None, timeout=30.0)


def _drive_rows(db: sqlite3.Connection) -> list[dict[str, Any]]:
    inert = {r[0] for r in db.execute("select drive from state where key = 'inert'")}
    drives = sorted(r[0] for r in db.execute("select distinct drive from state where key = 'seq'"))
    lanes: dict[str, list[str]] = {}
    for dr, sid in db.execute("select drive, id from subjects where kind = 'Lane' order by rowid"):
        lanes.setdefault(dr, []).append(sid)
    return [{"drive": dr, "lanes": lanes.get(dr, []), "inert": dr in inert} for dr in drives]


def format_drives(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "No stored drives."
    lines = ["Drives (pass CCU_DRIVE=<drive> or name a lane/subject id):"]
    for r in rows:
        ln = f"  lanes={','.join(r['lanes'])}" if r["lanes"] else ""
        tag = "  [inert]" if r["inert"] else ""
        lines.append(f"  {r['drive']}{ln}{tag}")
    return "\n".join(lines)


def resolve_terminal_drive(path: Path | str, kind: str, subject: str) -> tuple[str, Any, Any]:
    if not (db_path := Path(path)).is_file():
        return "passthrough", None, None
    try:
        with closing(_open_ro(db_path)) as db:
            if not _has_drive(db):
                return "passthrough", None, None
            subj = subject.strip() if isinstance(subject, str) else ""
            if not subj or kind == "problem":
                return "list", _drive_rows(db), None
            m_state = {r[0] for r in db.execute("select drive from state where drive = ? and key = 'seq'", (subj,))}
            m_sub = {r[0] for r in db.execute("select distinct drive from subjects where id = ?", (subj,))}
            m_mail = {
                r[0]
                for r in db.execute(
                    "select distinct drive from subjects where kind = 'Ask' and json_valid(data) and json_extract(data, '$.mail') = ?",
                    (subj,),
                )
            }
            matches = sorted(m_state | m_sub | m_mail)
            if not matches and kind == "log":
                matches = sorted(r[0] for r in db.execute("select distinct drive from events where subject = ?", (subj,)))
            if len(matches) > 1:
                return "refused", f"ambiguous drive for {subj}; matching drives: {', '.join(matches)} (pass CCU_DRIVE=<drive>)", None
            if not matches:
                if kind in ("lane.configured", "log.drive"):
                    return "passthrough", None, None
                return "refused", f"unknown subject {subj} (not in any stored drive; pass CCU_DRIVE=<drive>)", None
            dr, eff_subject = matches[0], subject
            sub_row = db.execute("select kind from subjects where drive = ? and id = ?", (dr, subj)).fetchone()
            if kind == "spend" and (sub_row is None or sub_row[0] != "Ask"):
                eff_subject = ""
            elif kind == "show" and sub_row is None:
                eff_subject = ""
            elif kind == "log" and sub_row is None and subj in m_state:
                if db.execute("select 1 from events where drive = ? and subject = ? limit 1", (dr, subj)).fetchone() is None:
                    eff_subject = ""
            return "drive", dr, eff_subject
    except sqlite3.Error:
        return "passthrough", None, None


def read_request(
    path: Path | str, kind: str, subject: str, data: Mapping[str, Any], *,
    now: float | None = None, local: bool = True, drive: str | None = None, prof: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if not (db_path := Path(path)).is_file():
        return {"refused": f"no saved log at {db_path}"}
    try:
        with closing(_open_ro(db_path)) as db:
            return read_db(db, kind, subject, data, now=now, local=local, drive=drive, prof=prof)
    except sqlite3.Error as error:
        return {"refused": f"cannot read {db_path}: {error}"}
