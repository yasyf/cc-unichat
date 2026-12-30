from __future__ import annotations

import json
import re
from time import localtime, strftime
from typing import Any

import captain_hook as ch
from captain_hook.util.reqenv import getenv
from spawnllm import Label, LabelAnswer

type Row = dict[str, Any]
LEDE = (
    "That post or task is live; if it contradicts the owner's standing word below, fix it now with "
    "`--correct DECISION --field POINTER`, a retraction or `ccu stop <task>`, passing on his words, never your "
    "framing. `ccu show <id>` reads it whole:"
)
PICK_Q = (
    "The state is what a ccu command just posted. Each non-none option is an owner standing word or answered "
    "decision. Pick the one contradicting or constraining any plan, assumption, recommendation or question here — "
    "even in a passing sentence — not one it follows. None is equal when nothing conflicts or constrains it."
)
NONE_OPT, URL = "None: no standing word conflicts with or constrains this post.", re.compile(r"https?:\S+")
KINDS = {"say": "say", "decide": "decide", "page": "page", "ask": "lane.asked", "task": "task", "steer": "cci.record"}
TOOLS = {f"mcp__ccu__{v}": k for v, k in KINDS.items()}
MATCH = ch.Or(ch.Tool(*TOOLS), *(ch.Runs("ccu", v) for v in KINDS))
R1, ENV = '{"seq":1,"at":0,"subject":"s","data":{"words":"local"}}\n', {"HOOKS_CCU": "ccu", "HOOKS_CCU_RUN": "r1"}
P1, SUP = '{"data":"local"}', R1 + '{"seq":2,"at":0,"subject":"s","data":{"words":"local","supersedes":"ruling-1"}}\n'
CMD = {"ccu log": "", "ccu log --kind ruling": R1, "ccu log --kind decide --after": P1, "ccu log --kind say --text": P1}
D, S, HIT, NO = 'ccu decide a "$d"', '{"seq":1}', *({"pick": LabelAnswer(c, {c: 1}, 1)} for c in ("ruling-1", "none"))


def candidates(rulings: list[Row], answered: list[Row], decides: list[Row]) -> list[Row]:
    sup = {e["data"].get("supersedes") for e in rulings}
    titles = {d.get("replaces") or f"dec-{e['seq']}": d["doc"]["title"] for e in decides if (d := e["data"]).get("doc")}
    by_dec = {e["subject"]: e for e in answered if e["subject"] in titles}
    return [
        {"id": i, "at": e["at"], "label": e["subject"], "words": d["words"], "source": d.get("source", "")}
        for e in rulings
        if (i := f"ruling-{e['seq']}") not in sup and (d := e["data"])
    ] + [{"id": i, "at": e["at"], "label": titles[i], "words": e["data"]["answer"]} for i, e in by_dec.items()]


def pick(text: str, items: list[Row], evt: ch.BaseHookEvent) -> Row | None:
    raw = [" ".join(URL.sub("", f"{c['label']}: {c['words']} {c.get('source', '')}").split()) for c in items]
    q, *ct = (set(re.findall(r"[a-z0-9]{3,}", s.lower())) for s in [URL.sub(" ", text), *raw])
    w = {t: 1 / flat.count(t) for flat in ([t for ts in ct for t in ts],) for t in set(flat)}
    top = sorted(zip(items, raw, ct), key=lambda p: sum(w[t] for t in q & p[2]) / (sum(w[t] for t in p[2]) or 1))
    pool = [(c, d) for c, d, ts in reversed(top[-10:]) if q & ts]
    asked = {"pick": Label(PICK_Q, {"none": NONE_OPT} | {c["id"]: d[:500] for c, d in pool})}
    ans = r.answers["pick"] if pool and (r := evt.decide(f"The ccu post:\n{text[:6000]}", asked, timeout=2)) else None
    return next((c for c, _ in pool if c["id"] == ans.choice), None) if isinstance(ans, LabelAnswer) else None


@ch.on(
    ch.Event.PostToolUse,
    only_if=[MATCH, ch.LambdaCondition(lambda _: bool(getenv("HOOKS_CCU")))],
    skip_if=[ch.FromSubagent()],
    tests={
        ch.Input(command=D, output=S, env=ENV, commands=CMD, decide=HIT): ch.Warn(pattern="ruling-1"),
        ch.Input(command='ccu say a "$d"', env=ENV, commands=CMD, decide=HIT): ch.Warn(pattern="ruling-1"),
        ch.Input(tool="mcp__ccu__decide", output=S, env=ENV, commands=CMD, decide=HIT): ch.Warn(pattern="ruling-1"),
        ch.Input(tool="mcp__ccu__show", output=S, env=ENV, commands=CMD, decide=HIT): ch.Allow(),
        ch.Input(command=D, output=S, env=ENV, commands=CMD | {"ccu log --kind ruling": SUP}, decide=HIT): ch.Allow(),
        ch.Input(command=D, output=S, env=ENV, commands=CMD, decide=NO): ch.Allow(),
        ch.Input(command="ccu show ask-1", output=S, env=ENV, commands=CMD, decide=HIT): ch.Allow(),
        ch.Input(command=D, output=S, commands=CMD, decide=HIT): ch.Allow(),
        ch.Input(command=D, output=S, env=ENV, agent_id="s1", commands=CMD, decide=HIT): ch.Allow(),
    },
)
def surface_standing_words(evt: ch.PostToolUseEvent) -> ch.HookResult | None:
    ccu, run, resp, call = str(getenv("HOOKS_CCU")), getenv("HOOKS_CCU_RUN"), evt.tool_response, evt.ctx.call_cli
    out = str(resp["stdout"] if "stdout" in resp else json.dumps(resp)) if isinstance(resp, dict) else str(resp or "")
    kind = TOOLS.get(evt.tool_name or "") or next(
        KINDS[v] for c in reversed(evt.cmd.calls("ccu")) if (v := (c.verb_argv[1:2] or ("",))[0]) in KINDS
    )
    n = int(s[-1]) if (s := re.findall(r'"seq"\s*:\s*(\d+)', out)) else 0
    txt = f'"seq": {m[1]}' if kind == "cci.record" and (m := re.search(r"#(\d+)", out)) else f'"{run}"' if run else ""
    tail = ("--after", str(n - 1), "--before", str(n + 1)) if n else ("--text", txt) if txt else ()
    qs = [(kind, *tail, "--limit", "1"), *((k, "--limit", "10000") for k in ("ruling", "decision.answered", "decide"))]
    env = {"CCU_RUN": str(run)}
    raw = [call([ccu, "log", "--kind", *q], timeout=5, env=env, throw=False) or "" for q in qs] if tail else [""] * 4
    posted, rs, ans, decs = ([json.loads(x) for x in s.splitlines() if x.strip()] for s in raw)
    got = pick(json.dumps(posted[-1]["data"]), candidates(rs, ans, decs), evt) if posted else None
    if not got or not evt.ctx.s.unseen([got["id"]], scope="standing"):
        return None
    k, w = (" ".join(got[f].split())[:n] for f, n in (("label", 160), ("words", 240)))
    return evt.context(LEDE, f"```\n{got['id']} {strftime('%Y-%m-%d %H:%M %Z', localtime(got['at']))} {k}: {w}\n```")
