"""Pure-stdlib bounded indexed SQLite mode=ro reader for local ccu show, spend and log."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import tomllib
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from datetime import time as clock_time
from itertools import takewhile
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

META, BUDGET, JOB, BOX, HOLD_BOX = "lane-meta", "budget", "job", "box", "hold-box"
DECISIONS = frozenset(("Decision", "Approval", "PastQueue", "Raise"))
RANKS = {"0": "incident", "1": "priority", "2": "other", "meta": "meta"}
RED = frozenset({"failure", "error", "cancelled", "timed_out", "action_required", "startup_failure"})
BLOCK = re.compile(r"^(?:[#>|]|```|<|[-*+] |\d+\. |---+)")
COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
REF = re.compile(r"\{([^{}|\s]+)\|([^{}]+)\}")
MARKDOWN_LINK = re.compile(r"\[([^\]\n]+)\]\([^)\s]+\)")
RAISED = re.compile(r"Raise \$([\d,]+) today")
PR_FIELDS = ("url", "title", "state")


def _merge(base: Mapping[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    deep = {k: _merge(base[k], v) for k, v in over.items() if isinstance(v, dict) and isinstance(base.get(k), dict)}
    return dict(base) | dict(over) | deep


def profiles() -> dict[str, Any]:
    base = tomllib.loads((Path(__file__).resolve().parent.parent / "cc_unichat/profiles.toml").read_text())
    cfg = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config")) / "unichat/config.toml"
    return _merge(base, tomllib.loads(cfg.read_text())) if cfg.is_file() else base


def dec(v: Any) -> Any:
    if type(v) is dict:
        if len(v) == 1:
            match next(iter(v.items())):
                case ("~w", [list(u), d, bool(o)]):
                    return {"until": sorted(u), "deadline": d, "owner": o}
                case ("~s", list(xs)):
                    return [dec(x) for x in xs]
                case ("~t", list(xs)):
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


def _by_ids(db: sqlite3.Connection, ids: Iterable[str], out: dict[str, tuple[str, dict[str, Any]]]) -> None:
    need = [i for i in dict.fromkeys(ids) if i and i not in out]
    for off in range(0, len(need), 400):
        chunk = need[off : off + 400]
        q = f"select id, kind, data from subjects where id in ({','.join('?' * len(chunk))})"
        for sid, kind, data in db.execute(q, chunk):
            out[sid] = _row(kind, data)


def _open_rows(db: sqlite3.Connection, cols: str, extra: str = "", params: Sequence[Any] = ()) -> sqlite3.Cursor:
    where = f"where json_valid(data) and json_extract(data, '$.wait') is not null{extra}"
    try:
        return db.execute(f"select {cols} from subjects indexed by subjects_open {where}", params)
    except sqlite3.OperationalError:
        return db.execute(f"select {cols} from subjects {where}", params)


def _open(db: sqlite3.Connection, kinds: Sequence[str] = ()) -> dict[str, tuple[str, dict[str, Any]]]:
    tail = f" and kind in ({','.join('?' * len(kinds))})" if kinds else ""
    return {sid: _row(kind, data) for sid, kind, data in _open_rows(db, "id, kind, data", f"{tail} order by rowid", kinds)}


def _budget(db: sqlite3.Connection, prof: Mapping[str, Any]) -> dict[str, Any]:
    row = db.execute("select data from subjects where id = ?", (BUDGET,)).fetchone()
    if row is not None:
        return dec(json.loads(row[0]))
    d = prof["budget"]
    ceilings = {str(r): float(v) for r, v in d["ceilings"].items()}
    floats = {k: float(v) for k in ("drive", "meta_base") if (v := d.get(k)) is not None}
    return {"id": BUDGET, "ceilings": ceilings, "meta": d["meta"], "zone": d["zone"], **floats}


def _bounds(at: float, zone: str) -> tuple[float, float]:
    day = datetime.fromtimestamp(at, tz := ZoneInfo(zone)).date()
    return datetime.combine(day, clock_time(), tz).timestamp(), datetime.combine(day + timedelta(1), clock_time(), tz).timestamp()


def _today(at: float, zone: str) -> str:
    return datetime.fromtimestamp(at, ZoneInfo(zone)).date().isoformat()


def _clock(zone: str, ts: float, fmt: str = "%a %-I:%M %p %Z") -> str:
    return datetime.fromtimestamp(ts, ZoneInfo(zone)).strftime(fmt)


def _host(r: Mapping[str, Any], roles: Mapping[str, Any]) -> str | None:
    if r["role"] == JOB:
        return "local" if r.get("host") == "local" else BOX
    return roles.get(r["role"], {}).get("host")


def _local(r: Mapping[str, Any], roles: Mapping[str, Any]) -> bool:
    return _host(r, roles) == "local"


def _boxed(r: Mapping[str, Any], roles: Mapping[str, Any]) -> bool:
    return _host(r, roles) in ("remote", BOX)


def _model_of(r: Mapping[str, Any]) -> str | None:
    if r.get("model"):
        return r["model"]
    by: Counter[str] = Counter()
    for k, n in (r.get("tokens") or {}).items():
        if m := k.partition("/")[0] if "/" in k else "":
            by[m] += n
    return max(by, key=by.__getitem__) if by else None


def _deps(t: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(d for d in t.get("after") or () if isinstance(d, str) and d))


def _load_deps(db: sqlite3.Connection, tasks: Iterable[Mapping[str, Any]], subs: dict[str, tuple[str, dict[str, Any]]]) -> None:
    frontier = [d for t in tasks for d in _deps(t) if d not in subs]
    while frontier:
        before = set(subs)
        _by_ids(db, frontier, subs)
        frontier = [
            d
            for sid in subs.keys() - before
            if subs[sid][0] == "Task"
            for d in _deps(subs[sid][1])
            if d not in subs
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
    for d in _deps(task):
        if (st := _dep_state(subs, d, always=d in always, yield_for=task["id"])) != "ready":
            (w if st == "waiting" else f).append(d)
    return w, f


def _blocked_by(
    subs: Mapping[str, tuple[str, dict[str, Any]]], task: Mapping[str, Any], running_about: frozenset[str]
) -> dict[str, str]:
    w, f = _blockers(subs, task)
    if not (w or f):
        return {}
    out: dict[str, str] = {}
    for d in _deps(task):
        if d in f:
            out[d] = _dep_state(subs, d)
        elif d in w:
            kind, s = subs[d]
            if kind in DECISIONS:
                out[d] = "open"
            else:
                out[d] = "running" if d in running_about else "blocked" if any(_blockers(subs, s)) else "queued"
    return out


def _generations(subs: Mapping[str, tuple[str, dict[str, Any]]], tasks: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    memo: dict[str, int] = {}

    def depth(tid: str, stack: frozenset[str] = frozenset()) -> int:
        if tid in memo:
            return memo[tid]
        entry = subs.get(tid)
        if not entry or entry[0] != "Task" or tid in stack:
            return 0
        nxt = stack | {tid}
        g = max((depth(d, nxt) + 1 for d in _deps(entry[1]) if (e := subs.get(d)) and e[0] == "Task"), default=0)
        return memo.setdefault(tid, g)

    return {t["id"]: depth(t["id"]) for t in tasks}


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
    db: sqlite3.Connection, subs: Mapping[str, tuple[str, dict[str, Any]]], ask: Mapping[str, Any]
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
        "select 1 from subjects where json_valid(data) and json_extract(data, '$.ask') is not null and json_extract(data, '$.ask') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1",
        (aid,),
    ).fetchone() or db.execute(
        "select 1 from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind not in ('Ask', 'Run', 'Defect') limit 1",
        (aid,),
    ).fetchone()
    return None if hit else card


def _ask_of(db: sqlite3.Connection, subs: Mapping[str, tuple[str, dict[str, Any]]], sid: str) -> str | None:
    if (entry := subs.get(sid)) is None:
        return None
    kind, s = entry
    if kind == "Ask":
        return sid
    if kind == "Run" and (ab := subs.get(s.get("about") or "")) and ab[0] == "Lane":
        found = [subs[aid][1] for aid in s.get("asks") or () if aid in subs and subs[aid][0] == "Ask"]
        real = [a for a in found if _answered_card(db, subs, a) is None] or found
        return real[0]["id"] if len(real) == 1 else None
    if about := s.get("about"):
        return _ask_of(db, subs, about)
    if (aid := s.get("ask")) and (ae := subs.get(aid)) and ae[0] == "Ask":
        return aid
    return None


def _ask_drives(subs: Mapping[str, tuple[str, dict[str, Any]]], works: set[str], ids: Iterable[str | None]) -> dict[str | None, str | None]:
    found: dict[str | None, str | None] = {}
    for start in ids:
        path, aid = [start], start
        while aid not in found and (e := subs.get(aid or "")) and e[0] == "Ask" and aid not in works:
            ask = e[1]
            aid = ask.get("parent") or (subs[ask["about"]][1].get("ask") if ask.get("about") in subs else None)
            path.append(aid)
        hit = found[aid] if aid in found else aid if (e := subs.get(aid or "")) and e[0] == "Ask" else None
        found |= dict.fromkeys(path, hit)
    return found


def _rank(subs: Mapping[str, tuple[str, dict[str, Any]]], r: Mapping[str, Any]) -> str:
    lane = _lane_of(subs, r["id"])
    found = subs.get(lane or "")
    return str(found[1].get("rank", 2)) if found and found[0] == "Lane" else "0" if lane is None and r["role"] == "judge" else "2"


def _key_of(db: sqlite3.Connection, subs: Mapping[str, tuple[str, dict[str, Any]]], r: Mapping[str, Any], works: set[str]) -> str:
    if (rk := _rank(subs, r)) != "2" or not works:
        return rk
    ids = r.get("asks") or () if (ab := subs.get(r.get("about") or "")) and ab[0] == "Lane" else (_ask_of(db, subs, r.get("about") or ""),)
    found = {d for aid in ids if (d := _ask_drives(subs, works, (aid,))[aid])}
    return next(iter(found)) if len(found) == 1 else rk


def _why_held(r: Mapping[str, Any]) -> str:
    ids = (r.get("wait") or {}).get("until") or ()
    return "spend" if BUDGET in ids else "quota" if HOLD_BOX in ids else "slot"


def _age(started: float | None, at: float) -> str:
    if started is None:
        return "starting"
    s = max(0, int(at - started))
    return f"{s}s" if s < 60 else f"{s // 60}m" if s < 3600 else f"{s // 3600}h{(s % 3600) // 60}m"


def _section(name: str, rows: list[str], total: int | None = None, top: int | None = None) -> str:
    if not rows:
        return f"{name}: none"
    more = [f"  +{len(rows) - top} more"] if top is not None and len(rows) > top else []
    return "\n".join([f"{name} ({len(rows) if total is None else total}):", *rows[:top], *more])


def _card_row(subs: Mapping[str, tuple[str, dict[str, Any]]], kind: str, d: Mapping[str, Any]) -> str:
    pr = kind in ("Approval", "PastQueue")
    cid = d["change"] if pr else d["id"]
    ch = subs[cid][1] if pr and cid in subs and subs[cid][0] == "Change" else None
    title = ((ch.get("title") if ch else None) or d.get("title") or (d.get("doc") or {}).get("title") or cid)[:60]
    return f"  {cid}  {'pr' if pr else 'decision'}  {d['lane']}  {title}"


def _hold_row(zone: str, h: Mapping[str, Any]) -> str:
    dl = (h.get("wait") or {}).get("deadline")
    return f"  {h['id']}  {h['why']}" + (f", frees {_clock(zone, dl)}" if dl is not None else "")


def _run_fenced(subs: Mapping[str, tuple[str, dict[str, Any]]], r: Mapping[str, Any]) -> bool:
    e = subs.get(r.get("about") or "")
    return bool(e and e[0] == "Task" and seq(r["id"]) < (e[1].get("needs") or {}).get("fence_seq", 0))


def _runnable(subs: Mapping[str, tuple[str, dict[str, Any]]], t: Mapping[str, Any]) -> bool:
    w = t.get("wait")
    return w is not None and w.get("deadline") is None and t.get("role") != "parent" and not any(_blockers(subs, t))


def _teardowns(db: sqlite3.Connection, lane_id: str) -> set[tuple[str, str]]:
    works = [
        dec(json.loads(data))
        for (data,) in db.execute(
            "select data from subjects where json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? and kind = 'Task' and json_extract(data, '$.needs.node') = 'work'",
            (lane_id,),
        )
    ]
    if not works:
        return set()
    wids = [w["id"] for w in works]
    ran: set[str] = set()
    for off in range(0, len(wids), 400):
        chunk = wids[off : off + 400]
        q = f"select json_extract(data, '$.about') from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') in ({','.join('?' * len(chunk))}) and kind = 'Run' and json_extract(data, '$.role') != 'judge' and (json_extract(data, '$.started') is not null or json_extract(data, '$.stream') is not null)"
        ran.update(r[0] for r in db.execute(q, chunk))
    return {(w["ask"], d) for w in works if w["id"] in ran and not (w.get("needs") or {}).get("dropped") and (d := (w.get("needs") or {}).get("teardown"))}


def _runs_today(db: sqlite3.Connection, start: float) -> list[dict[str, Any]]:
    q = (
        "select rowid, data from subjects where json_valid(data) and json_extract(data, '$.wait') is not null and kind = 'Run' "
        "union select rowid, data from subjects where kind = 'Run' and json_valid(data) and json_extract(data, '$.finished') is not null and json_extract(data, '$.finished') >= ? order by 1"
    )
    return [dec(json.loads(data)) for _, data in db.execute(q, (start,))]


def _hosts(db: sqlite3.Connection, at: float, prof: Mapping[str, Any]) -> dict[str, Any]:
    zone, roles = _budget(db, prof)["zone"], prof["role"]
    start, end = _bounds(at, zone)
    runs = _runs_today(db, start)
    spent = [r for r in runs if ((r.get("wait") is not None and r.get("held") is None) or (r.get("finished") is not None and start <= r["finished"] < end))]
    loc = [
        {"run": r["id"], "role": r["role"], "about": r["about"], "started": r.get("started"), "finished": r.get("finished")}
        for r in runs
        if _local(r, roles) and r.get("started") is not None and r["started"] < end and (r.get("finished") or end) >= start
    ]
    rel = sum(1 for r in spent if r.get("finished") is not None and r.get("stream") and _boxed(r, roles))
    held = sorted(r["id"] for r in runs if r.get("wait") is not None and r.get("held") is not None)
    return {"released": rel, "held": held, "local": loc}


def _live(db: sqlite3.Connection, at: float, prof: Mapping[str, Any]) -> str:
    zone, subs = _budget(db, prof)["zone"], _open(db)
    tasks = [s for k, s in subs.values() if k == "Task"]
    _load_deps(db, tasks, subs)
    need = [s["change"] for k, s in subs.values() if k in ("Approval", "PastQueue")]
    need += [s["about"] for k, s in subs.values() if k == "Run" and s.get("lane") is None and s.get("about")]
    _by_ids(db, need, subs)
    running_about = frozenset(s["about"] for k, s in subs.values() if k == "Run" and s.get("held") is None and s["role"] != "judge")

    def ref(sid: str) -> str:
        return e[1]["change"] if (e := subs.get(sid)) and e[0] in ("Approval", "PastQueue") else sid

    open_asks = [s for k, s in subs.values() if k == "Ask"]
    open_decs = [(k, s) for k, s in subs.values() if k in DECISIONS]
    open_chgs = [s for k, s in subs.values() if k == "Change"]
    open_runs = [s for k, s in subs.values() if k == "Run"]
    open_lanes = sorted((s for k, s in subs.values() if k == "Lane"), key=lambda x: x["id"])
    lanes = []
    for ln in open_lanes:
        asks = [a for a in open_asks if a.get("lane") == ln["id"]]
        kids = [ref(s["id"]) for s in (*(d for _, d in open_decs), *open_chgs, *tasks) if s.get("lane") == ln["id"]]
        owner = any(d.get("lane") == ln["id"] for _, d in open_decs)
        on = [*filter(None, [ln.get("run")]), *sorted((ln.get("wait") or {}).get("until") or ()), *(ref(i) for a in asks for i in sorted((a.get("wait") or {}).get("until") or ()))]
        on = list(dict.fromkeys([*on, *kids, *(("owner",) if owner else ())]))
        if on:
            lanes.append(f"  {ln['id']}  waiting: {', '.join(on[:5])}" + (f" (+{len(on) - 5})" if len(on) > 5 else ""))
    runs = []
    for r in sorted((r for r in open_runs if r.get("held") is None), key=lambda r: (r.get("started") or at, r["id"])):
        h, ws = r.get("host"), r.get("workspace")
        box = f"{h} ({ws})" if h and ws and ws != h else h or ws
        runs.append(f"  {r['id']}  {r['role']}  {r.get('lane') or _lane_of(subs, r['id']) or '-'}  {_age(r.get('started'), at)}{f'  {box}' if box else ''}")
    busy = {r["about"] for r in open_runs if r["role"] != "judge" and not _run_fenced(subs, r)}
    free = [t for t in tasks if t["id"] not in busy]
    _by_ids(db, (t["lane"] for t in free), subs)
    stopped = {lid for t in free if (e := subs.get(lid := t["lane"])) and e[0] == "Lane" and e[1].get("stopped") is not None}
    tds = {k for lid in stopped for k in _teardowns(db, lid)}
    waiting = [t for t in free if (t["lane"] not in stopped or (t["ask"], (t.get("needs") or {}).get("item")) in tds) and _runnable(subs, t)]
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
    queue += [f"  {r['id']}  {r['role']}  {r.get('lane') or _lane_of(subs, r['id']) or '-'}  held ({_why_held(r)}, {r['about']})" for r in held_runs]
    holds = [_hold_row(zone, s) for _, (k, s) in sorted(subs.items()) if k == "Hold" and (s.get("wait") or {}).get("deadline")]
    blocked = [
        f"  {t['id']}  {t['role']}  {t['lane']}  blocked by {', '.join(f'{k} ({v})' for k, v in blk.items())}"
        for t in sorted(tasks, key=lambda t: seq(t["id"]))
        if (blk := _blocked_by(subs, t, running_about))
    ]
    cards = [_card_row(subs, k, d) for k, d in sorted(open_decs, key=lambda kd: (kd[1]["lane"], kd[1]["id"]))]
    parts = (("Lanes", lanes), ("Running", runs), ("Queued", queue), *(("Holds", holds),) * bool(holds), *(("Blocked", blocked),) * bool(blocked), ("Open cards", cards))
    return "\n".join(_section(name, rows) for name, rows in parts)


def _attention(db: sqlite3.Connection, prof: Mapping[str, Any], top: int = 10) -> str:
    zone, subs = _budget(db, prof)["zone"], _open(db)
    open_tasks = [s for k, s in subs.values() if k == "Task"]
    _load_deps(db, open_tasks, subs)
    _by_ids(db, (s["change"] for k, s in subs.values() if k in ("Approval", "PastQueue")), subs)
    runs = [s for k, s in subs.values() if k == "Run" and s["role"] != "judge"]
    held = Counter(_why_held(r) for r in runs if r.get("held") is not None)
    stops = sorted((why, n) for why, n in held.items() if why != "slot")
    tasks = [t for t in open_tasks if t["id"] not in {r["about"] for r in runs}]
    stuck = sorted(((t, f) for t in tasks if (f := _blockers(subs, t)[1])), key=lambda tf: seq(tf[0]["id"]))
    ready = sum(_runnable(subs, t) for t in tasks)
    pauses = sorted((s for k, s in subs.values() if k == "Hold"), key=lambda h: h["id"])
    red = sorted((s for k, s in subs.values() if k == "Change" and RED & set((s.get("checks") or {}).values())), key=lambda c: c["id"])
    cards = [_card_row(subs, k, d) for k, d in sorted(((k, s) for k, s in subs.values() if k in DECISIONS), key=lambda kd: (kd[1]["lane"], kd[1]["id"]))]
    holds = [_hold_row(zone, h) for h in pauses] + [f"  {n} run{'s' * (n > 1)} held for {why}" for why, n in stops]
    blocked = [f"  {t['id']}  {t['role']}  {t['lane']}  blocked by {', '.join(f'{d} ({_dep_state(subs, d)})' for d in f)}" for t, f in stuck]
    faults = [f"  {c['id']}  {c['lane']}  red: {', '.join(n for n, v in (c.get('checks') or {}).items() if v in RED)}" for c in red]
    parts = (("Waiting on you", cards, None), ("Holds", holds, len(pauses) + sum(n for _, n in stops)), ("Blocked", blocked, None), ("Faults", faults, None))
    quiet = f"{len(runs) - held.total()} running, {ready + held['slot']} ready to start, {len(tasks) - ready - len(stuck)} waiting on other work, {sum(k == 'Lane' for k, _ in subs.values())} open lanes"
    return "\n".join([*(_section(n, r, t, top) for n, r, t in parts), f"Quiet: {quiet}; `ccu show --all` lists every row."])


def _open_ask_tasks(db: sqlite3.Connection, lane: str | None, ids: Sequence[str]) -> list[dict[str, Any]]:
    if lane is None or not ids:
        return []
    out: list[dict[str, Any]] = []
    for off in range(0, len(ids), 400):
        chunk = ids[off : off + 400]
        extra = f" and kind = 'Task' and json_extract(data, '$.lane') = ? and json_extract(data, '$.ask') in ({','.join('?' * len(chunk))})"
        for (raw,) in _open_rows(db, "data", extra, (lane, *chunk)):
            if ((t := dec(json.loads(raw))).get("wait") or {}).get("deadline") is None and t.get("role") != "parent":
                out.append(t)
    return sorted(out, key=lambda t: seq(t["id"]))


def _pub_post(pid: str, raw: str) -> dict[str, Any] | None:
    p = dec(json.loads(raw))
    return p if p.get("ref") and not (p.get("returned") or p.get("draft") or p.get("gone") or pid.endswith(".thread")) else None


def _last_post(db: sqlite3.Connection, aid: str, targets: Sequence[str]) -> dict[str, Any] | None:
    best_rowid, best = 0, None
    q_about = "select rowid, id, data from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Post' and rowid > ? order by rowid desc"
    for tid in targets:
        for rid, pid, raw in db.execute(q_about, (tid, best_rowid)):
            if (p := _pub_post(pid, raw)) is not None:
                best_rowid, best = rid, p
                break
    n_after = db.execute("select count(*) from (select 1 from subjects where kind = 'Post' and rowid > ? limit 256)", (best_rowid,)).fetchone()[0]
    if not n_after:
        return best
    if n_after < 256:
        for _, pid, raw in db.execute("select rowid, id, data from subjects where kind = 'Post' and rowid > ? order by rowid desc", (best_rowid,)):
            if (p := _pub_post(pid, raw)) is None:
                continue
            ab = db.execute("select kind, case when json_valid(data) then json_extract(data, '$.ask') end from subjects where id = ?", (p["about"],)).fetchone()
            if ab is not None and ab[0] not in DECISIONS and ab[1] == aid:
                return p
        return best
    q_join = (
        "select p.rowid, p.id, p.data from subjects s cross join subjects p "
        "on json_valid(p.data) and json_extract(p.data, '$.about') is not null and json_extract(p.data, '$.about') = '' || s.id and p.kind = 'Post' "
        "where json_valid(s.data) and json_extract(s.data, '$.ask') is not null and json_extract(s.data, '$.ask') = ? "
        "and s.kind not in ('Decision','Approval','PastQueue','Raise') and p.rowid > ? order by p.rowid desc"
    )
    for _, pid, raw in db.execute(q_join, (aid, best_rowid)):
        if (p := _pub_post(pid, raw)) is not None:
            return p
    return best


def _ask_facts(db: sqlite3.Connection, ask: Mapping[str, Any], zone: str) -> dict[str, Any]:
    aid, src = ask["id"], ask["source"]
    if src != aid and db.execute("select 1 from subjects where id = ?", (src,)).fetchone() is not None:
        return {}
    children = db.execute(
        "select id, json_extract(data, '$.wait') is not null from subjects "
        "where kind = 'Ask' and json_valid(data) and json_extract(data, '$.parent') is not null and json_extract(data, '$.parent') = ?",
        (aid,),
    ).fetchall()
    live = _open_ask_tasks(db, ask.get("lane"), [aid, *(cid for cid, op in children if op)])
    rows = []
    if live:
        subs: dict[str, tuple[str, dict[str, Any]]] = {t["id"]: ("Task", t) for t in live}
        _load_deps(db, live, subs)
        open_runs = _open(db, ("Run",))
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
                row |= {k: _clock(zone, v) for k in ("started", "stepped") if (v := r.get(k)) is not None}
            if isinstance(eta := (t.get("needs") or {}).get("eta"), int | float) and not isinstance(eta, bool):
                row["lands"] = _clock(zone, float(eta))
            rows.append(row)
    last = None
    if (p := _last_post(db, aid, [aid, *(cid for cid, _ in children)])) is not None:
        last = {"post": p["id"], "at": _clock(zone, p["at"]), "summary": _flat(p["doc"])[:200]}
        if p.get("lands") is not None:
            last["lands"] = _clock(zone, p["lands"])
    return {"running": rows, "last_told": last}


def read_show(db: sqlite3.Connection, subject: str, data: Mapping[str, Any], at: float, prof: Mapping[str, Any]) -> dict[str, Any]:
    if data.get("list"):
        if not subject:
            rows = db.execute("select id, kind, json_extract(data, '$.wait') is not null from subjects where kind = 'Lane' order by rowid")
            return {sid: f"{kind} {'open' if op else 'closed'}" for sid, kind, op in rows}
        q = (
            "select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where json_valid(data) and json_extract(data, '$.lane') is not null and json_extract(data, '$.lane') = ? "
            "union select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where json_valid(data) and json_extract(data, '$.ask') is not null and json_extract(data, '$.ask') = ? "
            "union select rowid, id, kind, json_extract(data, '$.wait') is not null from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? order by 1"
        )
        return {sid: f"{kind} {'open' if op else 'closed'}" for _, sid, kind, op in db.execute(q, (subject, subject, subject))}
    if subject:
        row = db.execute("select kind, data from subjects where id = ?", (subject,)).fetchone()
        if row is None:
            return {"unknown": subject}
        kind, found = _row(row[0], row[1])
        if kind == "Task":
            runs = [
                r[0]
                for r in db.execute(
                    "select id from subjects where json_valid(data) and json_extract(data, '$.about') is not null and json_extract(data, '$.about') = ? and kind = 'Run' and json_extract(data, '$.role') != 'judge' order by rowid",
                    (subject,),
                )
            ]
            subs = {subject: (kind, found)}
            _load_deps(db, (found,), subs)
            gen = _generations(subs, (found,)).get(subject, 0) if found.get("after") else 0
            blk = {}
            if found.get("wait") is not None:
                open_runs = _open(db, ("Run",))
                ra = frozenset(s["about"] for _, s in open_runs.values() if s.get("held") is None and s["role"] != "judge")
                blk = _blocked_by(subs, found, ra)
            return found | {"runs": runs, "generation": gen} | ({"blocked_by": blk} if blk else {})
        if kind == "Change" and not data.get("json"):
            return short_change(found)
        if kind == "Ask":
            return found | _ask_facts(db, found, _budget(db, prof)["zone"])
        return found
    if data.get("json"):
        return _hosts(db, at, prof)
    return {"text": _live(db, at, prof) if data.get("full") else _attention(db, prof)}


def read_spend(db: sqlite3.Connection, at: float, prof: Mapping[str, Any]) -> dict[str, Any]:
    plan, roles = _budget(db, prof), prof["role"]
    zone = plan["zone"]
    start, end = _bounds(at, zone)
    all_runs = _runs_today(db, start)
    runs = [r for r in all_runs if (r.get("wait") is not None and r.get("held") is None) or (r.get("finished") is not None and start <= r["finished"] < end)]
    works = {r[0] for r in db.execute("select distinct json_extract(data, '$.ask') from subjects where kind = 'Task' and json_valid(data) and json_extract(data, '$.needs.node') = 'work'") if r[0]}
    subs: dict[str, tuple[str, dict[str, Any]]] = {r["id"]: ("Run", r) for r in runs}
    need: set[str] = {META, *works}
    for r in runs:
        need.update(x for x in (r.get("lane"), r.get("about"), *(r.get("asks") or ())) if x)
    while need:
        before = set(subs)
        _by_ids(db, need, subs)
        need = {
            x
            for sid in subs.keys() - before
            for x in (subs[sid][1].get("lane"), subs[sid][1].get("about"), subs[sid][1].get("ask"), subs[sid][1].get("parent"))
            if x and x not in subs
        }
    by_key: dict[str, float] = defaultdict(float)
    by: dict[str, dict[str, float]] = {k: defaultdict(float) for k in ("lane", "role", "model", "class", "ask")}
    total, kinds = sum(r.get("dollars", 0.0) for r in runs), defaultdict(int)
    for r in runs:
        if d := r.get("dollars", 0.0):
            lane = _lane_of(subs, r["id"])
            for k in (_key_of(db, subs, r, works), *(("meta",) if lane == META else ())):
                by_key[k] += d
            cols = {"lane": lane, "role": r["role"], "model": _model_of(r), "class": "meta" if lane == META else "product", "ask": _ask_of(db, subs, r["id"])}
            for k, v in cols.items():
                by[k][v or "unknown"] += d
        for key, count in (r.get("tokens") or {}).items():
            kinds[key.rpartition("/")[2]] += count
    merged = db.execute(
        "select count(*) from subjects where kind = 'Change' and json_valid(data) and json_extract(data, '$.status') = 'merged' and json_extract(data, '$.active') >= ? and json_extract(data, '$.active') < ?",
        (start, end),
    ).fetchone()[0]
    answered = db.execute(
        "select count(distinct json_extract(data, '$.about')) from subjects where kind = 'Post' and json_valid(data) and json_extract(data, '$.done') = 1 and json_extract(data, '$.at') >= ? and json_extract(data, '$.at') < ?",
        (start, end),
    ).fetchone()[0]
    day, adds = _today(at, zone), defaultdict(float)
    for (raw,) in db.execute("select data from subjects where kind = 'Raise'"):
        r = dec(json.loads(raw))
        if r.get("day") == day and (m := RAISED.fullmatch(r.get("answer") or "")):
            adds[r["key"]] += r["amount"] if r["answer"] == r["label"] else float(m[1].replace(",", ""))
    mr = str(subs[META][1].get("rank", 2)) if META in subs and subs[META][0] == "Lane" else "2"

    def ceiling(k: str) -> float:
        if k == "meta":
            base = plan["meta"] * ceiling(mr) if plan.get("meta_base") is None else plan["meta_base"]
        else:
            base = plan["ceilings"].get(k, plan["ceilings"]["2"] if k in RANKS or plan.get("drive") is None else plan["drive"])
        return base + adds.get(k, 0.0)

    def dname(k: str) -> str:
        a = subs[k][1]
        return (a.get("title") or a["words"]).strip().split("\n", 1)[0]

    product, meta = by["class"].get("product", 0.0), by["class"].get("meta", 0.0)
    caps = {
        RANKS[k] if k in RANKS else f"drive {dname(k)} ({k})": [by_key[k], ceiling(k)]
        for k in (*plan["ceilings"], *sorted((k for k in by_key if k not in RANKS), key=seq), "meta")
    }
    loc = [
        {"run": r["id"], "role": r["role"], "about": r["about"], "started": r.get("started"), "finished": r.get("finished")}
        for r in all_runs
        if _local(r, roles) and r.get("started") is not None and r["started"] < end and (r.get("finished") or end) >= start
    ]
    rel = sum(1 for r in runs if r.get("finished") is not None and r.get("stream") and _boxed(r, roles))
    held = sorted(r["id"] for r in all_runs if r.get("wait") is not None and r.get("held") is not None)
    out: dict[str, Any] = {"day": day, "dollars": total, "by": {k: dict(v) for k, v in by.items()}, "tokens": dict(kinds)}
    out |= {"ceilings": caps, "per_merged_change": product / merged if merged else None, "per_answered_ask": product / answered if answered else None}
    return out | {"meta_share": meta / total if total else 0.0, "released": rel, "held": held, "local": loc}


def read_log(db: sqlite3.Connection, subject: str, data: Mapping[str, Any], saved_seq: int) -> dict[str, Any]:
    clauses = [("kind = ?", data.get("of", "")), ("subject = ?", subject)]
    where, terms = " and ".join(c for c, v in clauses if v) or "1", tuple(v for _, v in clauses if v)
    after, before, limit = data.get("after", 0), data.get("before") or saved_seq + 1, data.get("limit", 50)
    if not (text := data.get("text", "")):
        q = f"select seq, at, kind, subject, data from events where seq > ? and seq < ? and ({where}) order by seq desc limit ?"
        rows = db.execute(q, (after, before, *terms, limit)).fetchall()
        return {"events": [{"seq": s, "at": a, "kind": k, "subject": sub, "data": json.loads(d)} for s, a, k, sub, d in reversed(rows)]}
    if not (drive := data.get("drive") or _drive_lane(db, data.get("run") or "")):
        return {"refused": "a text search reads one drive's events: name it with --drive, or search from its run"}
    if len(text) < 3:
        return {"refused": "a text search needs at least 3 characters"}
    q = f"select seq, at, kind, subject, events.data from search cross join events on seq = search.rowid where search match ? and search.rowid > ? and search.rowid < ? and ({where}) order by search.rowid desc limit ?"
    match = f'drive : "\x1f{drive.replace('"', '""')}\x1f" AND data : "{text.replace('"', '""')}"'
    rows = db.execute(q, (match, after, before, *terms, limit)).fetchall()
    return {"events": [{"seq": s, "at": a, "kind": k, "subject": sub, "data": json.loads(d)} for s, a, k, sub, d in reversed(rows)]}


@contextmanager
def _snapshot(db: sqlite3.Connection) -> Any:
    db.execute("begin deferred")
    try:
        row = db.execute("select value from state where key = 'seq'").fetchone()
        if row is not None:
            saved_seq = json.loads(row[0])
        elif db.execute("select 1 from events limit 1").fetchone() is not None:
            raise RuntimeError("saved state is not ready yet; try again shortly")
        else:
            saved_seq = 0
        yield saved_seq
    finally:
        if db.in_transaction:
            db.execute("rollback")


now_fn = time.time


def read_db(db: sqlite3.Connection, kind: str, subject: str, data: Mapping[str, Any], *, now: float | None = None) -> dict[str, Any]:
    at = now_fn() if now is None else now
    try:
        with _snapshot(db) as saved_seq:
            if kind == "log":
                return read_log(db, subject, data, saved_seq)
            prof = profiles()
            return read_spend(db, at, prof) if kind == "spend" else read_show(db, subject, data, at, prof)
    except RuntimeError as error:
        return {"refused": str(error)}


def read_request(path: Path | str, kind: str, subject: str, data: Mapping[str, Any], *, now: float | None = None) -> dict[str, Any]:
    db_path = Path(path)
    if not db_path.is_file():
        return {"refused": f"no saved log at {db_path}"}
    try:
        with closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None, timeout=30.0)) as db:
            return read_db(db, kind, subject, data, now=now)
    except sqlite3.Error as error:
        return {"refused": f"cannot read {db_path}: {error}"}
