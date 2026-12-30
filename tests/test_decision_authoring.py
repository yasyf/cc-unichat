from __future__ import annotations

import asyncio
import copy
import html
import importlib.util
import json
import re
import textwrap
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner

from cc_unichat import cli, pages, picture
from cc_unichat.cli import main
from cc_unichat.doc import Doc, DocError
from cc_unichat.reduce import RULES

SKILL = Path(__file__).parent.parent / "cc_unichat" / "plugin" / "skills" / "authoring-decisions"
EXAMPLE = SKILL / "examples" / "receipt"
CARD = json.loads((EXAMPLE / "card.json").read_text())
PAGE = json.loads((EXAMPLE / "page.json").read_text())
PICTURE = SKILL / "examples" / "picture"
PICTURE_CARD = json.loads((PICTURE / "card.json").read_text())
PICTURE_PAGE = json.loads((PICTURE / "page.json").read_text())
HIDDEN = '<button type="button" class="kit-btn" data-option="Wait for the check" aria-pressed="false">'
TRIAL = """<!doctype html><html><head><meta charset="utf-8"></head><body>
<cc-page id="page"></cc-page><script type="application/json" id="doc">DOC</script>
<script type="module">import "./node_modules/cc-ui/dist/cc-page.js";
document.getElementById("page").doc = JSON.parse(document.getElementById("doc").textContent);</script>
</body></html>"""
WALK = """(async () => {
  const frame = await new Promise((done) => {
    const look = () => {
      const src = document.getElementById("page").shadowRoot?.querySelector("iframe[data-cc-frame]")?.srcdoc;
      if (!src) return requestAnimationFrame(look);
      const copy = document.createElement("iframe");
      copy.style.cssText = `display:block;border:0;width:${innerWidth}px;height:${innerHeight}px`;
      copy.onload = () => done(copy);
      copy.srcdoc = src;
      document.body.prepend(copy);
    };
    look();
  });
  const d = frame.contentDocument;
  const unclipped = (el) => el.scrollHeight <= el.clientHeight + 1 && el.scrollWidth <= el.clientWidth + 1;
  const now = () => {
    const screen = d.getElementById("screen"), say = d.getElementById("say");
    const box = say.getBoundingClientRect();
    return {
      option: d.querySelector("[data-option][aria-pressed=true]").dataset.option,
      view: d.querySelector("[data-view][aria-pressed=true]").dataset.view,
      at: d.getElementById("at").textContent,
      say: say.textContent,
      screen: screen.innerHTML,
      visible: unclipped(screen) && unclipped(say) && box.height > 0 && box.bottom <= innerHeight,
    };
  };
  const steps = [now()];
  d.querySelector("[data-view=fail]").click();
  steps.push(now());
  d.querySelector("[data-option='Two messages']").click();
  steps.push(now());
  const clock = d.getElementById("t");
  clock.value = "4.5";
  clock.dispatchEvent(new Event("input", { bubbles: true }));
  steps.push(now());
  d.querySelector("details summary").click();
  const hidden = d.querySelector("[data-option='Wait for the check']");
  hidden.click();
  steps.push(now());
  const pressed = hidden.getBoundingClientRect(), result = d.getElementById("result").getBoundingClientRect();
  d.querySelector("[data-option='Two messages']").click();
  steps.push(now());
  document.documentElement.dataset.trial = JSON.stringify({
    opened: Number(d.documentElement.dataset.openedMs),
    errors: frame.contentWindow.pageErrors,
    together: pressed.top >= 0 && result.bottom <= innerHeight,
    open: d.querySelector("details").open,
    steps,
  });
})()"""


def load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, SKILL / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


lint, pack = load("lint"), load("pack")


def options(card: dict[str, Any]) -> dict[str, Any]:
    return next(b for b in card["blocks"] if b["kind"] == "options")


def applet(page: dict[str, Any]) -> dict[str, Any]:
    return next(b for b in page["blocks"] if b["kind"] == "custom")


def test_the_example_passes_and_its_page_carries_its_applet_sources() -> None:
    assert (lint.check(CARD, PAGE), pack.pack(EXAMPLE)) == ([], PAGE)


def test_shipped_skill_compare_example_passes_lint_unchanged() -> None:
    skill = (SKILL / "SKILL.md").read_text()
    match = re.search(
        r"Compare piece \(`kit\.ui\.compare`\):.*?```html\n(.*?)\n[ \t]*```\s*```js\n(.*?)\n[ \t]*```",
        skill,
        re.S,
    )
    assert match is not None, "Compare piece html/js example missing from SKILL.md"
    html_src, js_src = (textwrap.dedent(part).strip() for part in match.groups())
    card = {
        "title": "Run checks before or during the synthetic build?",
        "blocks": [
            {
                "kind": "story",
                "happened": "Synthetic builds wait when every check runs before output starts.",
                "matters": "The pick trades extra delay for safer output.",
            },
            {
                "kind": "visual",
                "visual": "mermaid",
                "source": "flowchart TD\n  a[Option A] --> checks[Checks] --> out[Output]\n  b[Option B] --> out",
                "caption": "Where each mode runs its checks",
            },
            {
                "kind": "table",
                "columns": ["Option", "Mode", "Latency"],
                "rows": [
                    ["Option A", "Safe", "20 ms"],
                    ["Option B", "Fast", "8 ms"],
                ],
            },
            {
                "kind": "options",
                "options": [{"label": "Option A"}, {"label": "Option B"}],
                "recommended": "Option A",
                "reason": "Keeps checks safe before writing output.",
            },
        ],
    }
    page = {
        "title": card["title"],
        "summary": "Compare both synthetic build modes side by side before picking on the card.",
        "glance": {
            "tone": "warn",
            "status": "Waiting on your pick.",
            "next": "Tap either option below to inspect latency.",
        },
        "blocks": [
            {"kind": "custom", "title": "Compare synthetic modes", "html": html_src, "code": js_src},
            {
                "kind": "risk",
                "tone": "warn",
                "title": "What would change this",
                "text": "If every build input is already verified upstream, Fast mode carries no extra risk.",
            },
            {
                "kind": "table",
                "fold": True,
                "title": "Where the numbers come from",
                "columns": ["Measure", "Value", "Source"],
                "rows": [
                    ["Option A latency", "20 ms", "Supplied synthetic benchmark"],
                    ["Option B latency", "8 ms", "Supplied synthetic benchmark"],
                ],
            },
        ],
    }
    assert lint.check(card, page) == []
    pages.check(page)


def test_the_picture_example_passes_pack_lint_and_schema() -> None:
    Doc.of(PICTURE_CARD)
    assert (lint.check(PICTURE_CARD, PICTURE_PAGE), pack.pack(PICTURE)) == ([], PICTURE_PAGE)
    pages.check(PICTURE_PAGE)


def test_a_fifth_option_passes_once_the_applet_holds_it_one_tap_away() -> None:
    card, page = copy.deepcopy(CARD), copy.deepcopy(PAGE)
    options(card)["options"].append({"label": "Email receipt"})
    next(b for b in card["blocks"] if b["kind"] == "table")["rows"].append(["Email receipt", "by email", "none", "-"])
    fifth = HIDDEN.replace("Wait for the check", "Email receipt") + "Email receipt</button>"
    more = applet(page)["html"].replace("1 more option", "2 more options")
    applet(page)["html"] = more.replace("</details>", f"{fifth}\n  </details>")
    assert lint.check(card, page) == []


def story_below_choices(card: dict[str, Any], page: dict[str, Any]) -> None:
    card["blocks"].append(card["blocks"].pop(0))


def long_story(card: dict[str, Any], page: dict[str, Any]) -> None:
    card["blocks"][0]["matters"] += " It also decides how many support tickets arrive, and which team answers them."


def rename_option(card: dict[str, Any], page: dict[str, Any]) -> None:
    options(card)["options"][1]["label"] = "Show a bar"


def second_name_on_a_button(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["html"] = applet(page)["html"].replace("bar</button>", "bar<small>Calm</small></button>")


def option_dropped_from_applet(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["html"] = applet(page)["html"].replace(HIDDEN + "Wait for the check</button>", "")


def every_option_in_view(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["html"] = re.sub(r"<details.*?<summary>.*?</summary>|</details>", "", applet(page)["html"], flags=re.S)


def result_below_text(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["html"] = applet(page)["html"].replace('<div id="result"', '<p>Pick one.</p>\n<div id="result"')


def answer_inside_applet(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["code"] += '\nkit.answer("card", "Update in place");'


def fetched_library(card: dict[str, Any], page: dict[str, Any]) -> None:
    applet(page)["html"] += '<script src="https://cdn.example.com/chart.js"></script>'


def second_control(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["blocks"].append(copy.deepcopy(options(card)))


def choices_listed_again(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["blocks"].append(copy.deepcopy(next(b for b in card["blocks"] if b["kind"] == "table")))


def page_title_drifts(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["title"] = "When should the receipt go out?"


def internal_id(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["blocks"][1]["text"] += " See dec-4512 for the run."


def verdict_in_prose(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["summary"] = "I recommend the first option."


def repeated_sentence(card: dict[str, Any], page: dict[str, Any]) -> None:
    page["summary"] = card["blocks"][0]["happened"]


def recommended_not_first(card: dict[str, Any], page: dict[str, Any]) -> None:
    options(card)["recommended"] = "Two messages"


@pytest.mark.parametrize(
    ("breaks", "says"),
    [
        (story_below_choices, "card must open with a short story"),
        (long_story, "story runs past 40 words"),
        (rename_option, "card table's first column"),
        (second_name_on_a_button, "show its label alone"),
        (option_dropped_from_applet, "must be every card label"),
        (every_option_in_view, "show the best two or three"),
        (result_below_text, "one aria-live result directly after"),
        (answer_inside_applet, "applet uses kit.answer"),
        (fetched_library, "the frame has no network"),
        (second_control, "must not carry an options block"),
        (choices_listed_again, "page repeats the card's table of choices"),
        (page_title_drifts, "page title must repeat"),
        (internal_id, "internal name"),
        (verdict_in_prose, "recommends outside the options block"),
        (repeated_sentence, "repeats a sentence from the card"),
        (recommended_not_first, "'recommended' must name the first option"),
    ],
)
def test_each_rule_catches_its_break(breaks: Any, says: str) -> None:
    card, page = copy.deepcopy(CARD), copy.deepcopy(PAGE)
    breaks(card, page)
    assert [p for p in lint.check(card, page) if says in p], lint.check(card, page)


@pytest.mark.anyio
@pytest.mark.parametrize("size", [(390, 844), (1280, 800)], ids=["phone", "desktop"])
async def test_the_example_opens_at_once_and_each_trial_keeps_what_came_before(
    tmp_path: Path, size: tuple[int, int]
) -> None:
    (root := tmp_path / "site").mkdir()
    (root / "index.html").write_text(TRIAL.replace("DOC", json.dumps(PAGE).replace("</", "<\\/")))
    (root / "node_modules").symlink_to(picture.MODULES)
    async with await asyncio.start_server(picture.served(root), "127.0.0.1", 0) as server:
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/index.html"
        dom, _ = await picture.capture(url, tmp_path / "profile", size=size, wait=WALK)
    trial = json.loads(html.unescape(re.search(r'data-trial="([^"]*)"', dom)[1]))
    first, fail_early, two_early, two_late, hidden, back = trial["steps"]
    assert trial["opened"] <= 200, trial["opened"]
    assert (trial["errors"], trial["together"], trial["open"]) == ([], True, True)
    assert all(s["visible"] for s in trial["steps"])
    assert [(s["option"], s["view"], s["at"]) for s in trial["steps"]] == [
        ("Update in place", "pass", "At 1.0 s"),
        ("Update in place", "fail", "At 1.0 s"),
        ("Two messages", "fail", "At 1.0 s"),
        ("Two messages", "fail", "At 4.5 s"),
        ("Wait for the check", "fail", "At 4.5 s"),
        ("Two messages", "fail", "At 4.5 s"),
    ]
    assert len({first["screen"], fail_early["screen"], two_early["screen"], two_late["screen"], hidden["screen"]}) == 5
    assert fail_early["say"] != first["say"] and two_early["say"] != two_late["say"]
    assert "1 ping" in two_early["screen"] and "2 pings" not in two_early["say"] and "2 pings" in two_late["say"]
    assert (back["screen"], back["say"]) == (two_late["screen"], two_late["say"])


def test_sourced_decision_page_passes_and_unsourced_is_refused_before_send(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "HOME", tmp_path)
    runner = CliRunner()

    # Sourced receipt example passes pages.check, ccu check page lists sources, and ccu page reaches daemon
    pages.check(PAGE)
    ok = runner.invoke(main, ["check", "page", "-"], input=json.dumps(PAGE))
    assert ok.exit_code == 0, ok.output
    assert runner.invoke(main, ["page", "ask-1", json.dumps(PAGE)]).exit_code == 1
    payload = json.loads(ok.output)
    assert payload["ok"] is True and payload["kind"] == "page"
    by_num = {row["number"]: row for row in payload["numbers"]}
    assert set(by_num) == {"0", "0.2", "1", "2", "4", "5", "100"}
    assert "blocks[1] (risk)" in by_num["4"]["where"] and "applet" in by_num["4"]["where"]
    assert all("applet code" in by_num[n]["where"] for n in ("0", "1", "4"))
    assert all(row["source"] for row in payload["numbers"])

    # CSS dimensions, identifiers, SVG/DOM attributes, comments, and facts-listed code numbers do not false-positive
    noisy = copy.deepcopy(PAGE)
    applet(noisy)["css"] += "\n.extra{width:720px;font-size:15px;opacity:.45;z-index:99}\n"
    applet(noisy)["code"] += (
        '\n// comment 999\n/* block 888 */\nconst idx = 0, step = 1, step_7 = document.querySelector("#opt2");\n'
        'if (step_7) { step_7.style.width = "120px"; step_7.setAttribute("tabindex", "7"); }\n'
        'const bg = "rgba(0, 0, 0, 0.5)", hex = "#be123c", id = "ink-2";\n'
    )
    pages.check(noisy)
    assert lint.check(CARD, noisy) == []

    # Unrelated (non-decision-applet) pages with unsourced numbers pass untouched
    for unrelated in (
        {"title": "Rollout notes", "blocks": [{"kind": "text", "text": "Handled 73 requests in 19 ms."}]},
        {
            "title": "Live widget",
            "blocks": [{"kind": "custom", "html": "<p>99 active</p>", "code": "kit.live(() => {})", "height": 120}],
        },
    ):
        pages.check(unrelated)
        res = runner.invoke(main, ["check", "page", json.dumps(unrelated)])
        assert res.exit_code == 0 and json.loads(res.output) == {"ok": True, "kind": "page"}
        assert RULES["page"]({}, "ask-1", unrelated) is None

    # Unsourced code numbers, applet outputs, stale supporting blocks, and missing/incomplete source tables are refused
    def break_code_num(p: dict[str, Any]) -> None:
        applet(p)["code"] += "\nconst pad9 = 42;"

    def break_code_expr(p: dict[str, Any]) -> None:
        applet(p)["code"] += "\nconst est = `Est ${state.t * 3.5}`;"

    def break_js(p: dict[str, Any]) -> None:
        applet(p)["code"] += '\nconst extra = `${state.view === "fail" ? "Costs $180/mo" : "4 s"}`;'

    def break_html(p: dict[str, Any]) -> None:
        applet(p)["html"] += "<p>Estimated 25 jobs</p>"

    def break_support_fold(p: dict[str, Any]) -> None:
        p["blocks"].append({"kind": "text", "fold": True, "title": "Old bill", "text": "Previous run billed $180."})

    def break_risk(p: dict[str, Any]) -> None:
        p["blocks"][1]["text"] = p["blocks"][1]["text"].replace("4 s", "6 s")

    def break_missing_table(p: dict[str, Any]) -> None:
        p["blocks"].pop()

    def break_no_source_col(p: dict[str, Any]) -> None:
        p["blocks"][-1]["columns"] = ["Measure", "Value"]
        p["blocks"][-1]["rows"] = [r[:2] for r in p["blocks"][-1]["rows"]]

    def break_blank_source(p: dict[str, Any]) -> None:
        p["blocks"][-1]["rows"][0][2] = "-"

    for mutate, expected in (
        (break_code_num, "42"),
        (break_code_expr, "3.5"),
        (break_js, "180"),
        (break_html, "25"),
        (break_support_fold, "180"),
        (break_risk, "6"),
        (break_missing_table, "Where the numbers come from"),
        (break_no_source_col, "needs a Source column"),
        (break_blank_source, "needs an input fact or derivation"),
    ):
        bad = copy.deepcopy(PAGE)
        mutate(bad)
        with pytest.raises(DocError, match=re.escape(expected)):
            pages.check(bad)
        assert any(expected in err for err in lint.check(CARD, bad))
        assert expected in (RULES["page"]({}, "ask-1", bad) or "")
        chk = runner.invoke(main, ["check", "page", "-"], input=json.dumps(bad))
        snd = runner.invoke(main, ["page", "ask-1", json.dumps(bad)])
        assert chk.exit_code == 2 and expected in chk.output
        assert snd.exit_code == 2 and expected in snd.output


def test_lint_accepts_stated_no_applet_reason() -> None:
    prose = {"title": CARD["title"], "blocks": [{"kind": "text", "text": "Only one path applies here."}]}
    assert any("--no-applet" in p for p in lint.check(CARD, prose))
    assert lint.check(CARD, prose, no_applet="Binary policy signoff") == []


def test_lint_requires_card_visual_or_nonblank_reason() -> None:
    no_vis = copy.deepcopy(CARD)
    no_vis["blocks"] = [b for b in no_vis["blocks"] if b.get("kind") != "visual"]
    assert any("--no-visual" in p for p in lint.check(no_vis, PAGE))
    assert any("--no-visual" in p for p in lint.check(no_vis, PAGE, no_visual="   "))
    assert lint.check(no_vis, PAGE, no_visual="Purely verbal policy pick") == []
    blank_src = copy.deepcopy(CARD)
    next(b for b in blank_src["blocks"] if b.get("kind") == "visual")["source"] = "  "
    assert any("--no-visual" in p for p in lint.check(blank_src, PAGE))
    prose = {"title": CARD["title"], "blocks": [{"kind": "text", "text": "Only one path applies here."}]}
    assert any("--no-applet" in p for p in lint.check(no_vis, prose, no_visual="Purely verbal policy pick"))
    assert lint.check(no_vis, prose, no_applet="Binary policy signoff", no_visual="Purely verbal policy pick") == []


def test_eval_dashboard_fails_first_dead_tap_and_prefers_bundled_chromium(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = importlib.util.spec_from_file_location(
        "eval_dashboard_test", Path(__file__).parent.parent / "scripts" / "eval_dashboard.py"
    )
    assert spec is not None and spec.loader is not None
    ed = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ed)

    decision = {"id": "d-1", "recommended": "Rent press", "options": [{"id": "opt-a", "label": "Rent press"}]}
    cd = SimpleNamespace(ANSWER_KEYS={"drive", "id", "option_id", "request_id"})

    def run_case(
        width: int, working: set[str], log: list[tuple[str, str]] | None = None
    ) -> tuple[list[tuple[str, str]], list[dict[str, str]], dict[str, Any]]:
        actions = log if log is not None else []
        btns = [
            {"opt": "Rent press", "vis": True, "pressed": "true"},
            {"opt": "Split shift", "vis": True, "pressed": "false"},
            {"opt": "Backup", "vis": True, "pressed": "false"},
        ]
        store = SimpleNamespace(calls=[], seq=1)

        def act(kind: str, b: dict[str, Any]) -> None:
            actions.append((kind, b["opt"]))
            if b["opt"] in working:
                b["pressed"] = "true"

        def btn_loc(b: dict[str, Any]) -> Any:
            attrs = {"data-option": b["opt"], "aria-pressed": b["pressed"]}
            return SimpleNamespace(
                is_visible=lambda: b["vis"],
                get_attribute=lambda k: b["pressed"] if k == "aria-pressed" else attrs.get(k),
                inner_text=lambda: b["opt"],
                tap=lambda: act("tap", b),
                click=lambda: act("click", b),
            )

        def frame_locator(sel: str) -> Any:
            if "[aria-pressed='true']" in sel:
                target = next(b for b in btns if f'data-option="{b["opt"]}"' in sel)

                def wait_for(*, state: str = "visible", timeout: int = 0) -> None:
                    assert state == "visible" and timeout > 0
                    if target["pressed"] != "true":
                        raise TimeoutError("still unpressed")

                return SimpleNamespace(first=SimpleNamespace(wait_for=wait_for))
            return SimpleNamespace(count=lambda: len(btns), nth=lambda i: btn_loc(btns[i]))

        page = SimpleNamespace(
            viewport_size={"width": width, "height": 844},
            locator=lambda _sel: SimpleNamespace(first=SimpleNamespace(scroll_into_view_if_needed=lambda: None)),
            frame_locator=lambda _sel: SimpleNamespace(locator=frame_locator),
        )

        def fake_pick(_page: Any, *, option_id: str, check_dashboard: Any = None) -> dict[str, Any]:
            store.calls.append({"drive": "applet-eval", "id": "d-1", "option_id": option_id, "request_id": "req-1"})
            return {"request_id": "req-1", "receipt": 1}

        monkeypatch.setattr(ed, "pick_native_decision", fake_pick)
        monkeypatch.setattr(ed.time, "sleep", lambda _s: None)
        res = ed._verify_trial_and_native_receipt(page, cd, store, decision)
        return actions, store.calls, res

    dead_actions: list[tuple[str, str]] = []
    with pytest.raises(AssertionError, match="Trial tap did not press 'Split shift'"):
        run_case(390, {"Backup"}, dead_actions)
    assert dead_actions == [("tap", "Split shift")]

    actions, calls, res = run_case(390, {"Split shift"})
    assert actions == [("tap", "Split shift")] and len(calls) == 1
    assert res["trial_interaction"] == "tap" and res["trial_control"] == "Split shift"
    assert res["trial_control_pressed"] is True and res["trial_interaction_did_not_submit"] is True
    d_actions, d_calls, d_res = run_case(1280, {"Split shift"})
    assert d_actions == [("click", "Split shift")] and len(d_calls) == 1 and d_res["trial_interaction"] == "click"

    launch_calls: list[dict[str, Any]] = []

    def ok_launch(**kw: Any) -> Any:
        launch_calls.append(kw)
        return SimpleNamespace(version="161.0")

    _, info = ed._launch_chromium(SimpleNamespace(chromium=SimpleNamespace(launch=ok_launch)))
    assert launch_calls == [{"headless": True}] and info == {"source": "playwright_bundled", "version": "161.0"}

    fb_calls: list[dict[str, Any]] = []
    orig_err = RuntimeError("missing bundled chromium")

    def fb_launch(**kw: Any) -> Any:
        fb_calls.append(kw)
        raise orig_err

    with pytest.raises(RuntimeError, match="playwright install chromium") as exc_info:
        ed._launch_chromium(SimpleNamespace(chromium=SimpleNamespace(launch=fb_launch)))
    assert fb_calls == [{"headless": True}]
    assert "missing bundled chromium" in str(exc_info.value) and exc_info.value.__cause__ is orig_err
    assert "\n" not in str(exc_info.value)


@pytest.mark.anyio
async def test_offline_preview_uses_built_dashboard_renders_custom_text_glance_why_and_inert_answers(
    tmp_path: Path,
) -> None:
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location("preview_decision", root / "scripts" / "preview_decision.py")
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(mod := importlib.util.module_from_spec(spec))

    card = {
        "title": "Pick synthetic parcel lane?",
        "blocks": [
            {"kind": "story", "happened": "Synthetic volume doubled today.", "matters": "Pick trades speed for cost."},
            {"kind": "table", "columns": ["Option", "Cutoff", "Fee"], "rows": [["Express lane", "14:00", "$18"], ["Standard lane", "17:00", "$6"]]},
            {"kind": "options", "options": [{"label": "Express lane"}, {"label": "Standard lane"}], "recommended": "Express lane", "reason": "Clears the synthetic 14:00 dispatch."},
        ],
    }
    page = {
        "title": card["title"],
        "summary": "Compare both synthetic lanes before picking on the card.",
        "glance": {"tone": "warn", "status": "Waiting on pick", "next": "Try both lanes below", "why": "Express cutoff closes first."},
        "blocks": [
            {
                "kind": "custom",
                "title": "Try synthetic lanes",
                "text": "Explains the synthetic lane trial with {page-dec-99|lane notes} and <b>literal</b>.",
                "html": '<button type="button" data-option="Express lane" aria-pressed="true">Express lane</button>'
                '<button type="button" data-option="Standard lane" aria-pressed="false">Standard lane</button>'
                '<div id="result" aria-live="polite"></div>',
                "css": "#result{padding:6px 0}",
                "code": 'const { h, mount, Badge } = kit.ui; mount("#result", h(Badge, { variant: "secondary" }, "Kit ready"));'
                'document.documentElement.dataset.openedMs = "1";',
            },
            {"kind": "risk", "tone": "warn", "title": "What would change this", "text": "If the 14:00 truck leaves early, Express lane slips too."},
            {"kind": "table", "fold": True, "title": "Where the numbers come from", "columns": ["Measure", "Value", "Source"], "rows": [["Express fee", "$18", "Synthetic rate card"], ["Standard fee", "$6", "Synthetic rate card"]]},
        ],
    }
    card_path, page_path, out_path = tmp_path / "card.json", tmp_path / "page.json", tmp_path / "preview.html"
    card_path.write_text(json.dumps(card), encoding="utf-8")
    page_path.write_text(json.dumps(page), encoding="utf-8")
    assert mod.main(["--card", str(card_path), "--page", str(page_path), "--out", str(out_path), "--dashboard-dir", str(root / "cc_unichat" / "dashboard")]) == 0

    rendered = out_path.read_text("utf-8")
    head_html = rendered.split("</head>", 1)[0]
    assert "default-src 'none'" in head_html
    assert "ccu-preview" not in rendered and "PreviewApp" not in rendered and "readOfflinePreview" not in rendered
    assert "ccu-token" not in head_html and "<script src=" not in head_html and '<link rel="stylesheet"' not in head_html
    assert rendered.count("</script>") == 2

    check_js = """(async () => {
      const deadline = Date.now() + 8000;
      const waitFor = async (fn) => {
        while (Date.now() < deadline) { const v = fn(); if (v) return v; await new Promise((r) => setTimeout(r, 25)); }
        throw new Error("timed out waiting for offline preview");
      };
      const ws = await waitFor(() => document.querySelector('#workspace'));
      const textEl = await waitFor(() => ws.querySelector('[data-block-kind="custom"] .pb-block-text'));
      const whyEl = await waitFor(() => ws.querySelector('.decision-glance cc-page')?.shadowRoot?.querySelector('.cc-glance-why'));
      const frame = await waitFor(() => {
        const f = ws.querySelector('iframe.pb-custom-frame');
        return f && f.dataset.kitState === "ready" ? f : null;
      });
      const btn = await waitFor(() => ws.querySelector('.options-section .option-btn:not([disabled])'));
      btn.click();
      const savedBanner = await waitFor(() => {
        const el = ws.querySelector('#status-banner .status-text');
        return el && el.textContent.includes("preview only") ? el : null;
      });
      const undoBtn = await waitFor(() => ws.querySelector('.decision-undo-btn:not([disabled])'));
      const savedText = savedBanner.textContent?.trim() || "";
      undoBtn.click();
      const undoneBanner = await waitFor(() => {
        const el = ws.querySelector('#status-banner .status-text');
        return el && el.textContent.includes("Undid") ? el : null;
      });
      await waitFor(() => ws.querySelector('.options-section .option-btn:not([disabled])'));
      const blocked = await fetch("https://example.invalid/blocked");
      document.documentElement.dataset.previewCheck = JSON.stringify({
        drive: document.getElementById("drive-name")?.textContent?.trim(),
        offlineAttr: ws.getAttribute("data-offline-preview"),
        customText: textEl.textContent,
        customHtmlHasBoldTag: Boolean(textEl.querySelector("b")),
        glanceWhy: whyEl.textContent?.trim(),
        sandbox: frame.getAttribute("sandbox"),
        kitState: frame.dataset.kitState,
        kitError: frame.dataset.kitError || "",
        savedBanner: savedText,
        undoneBanner: undoneBanner.textContent?.trim() || "",
        blockedStatus: blocked.status,
        hasEventSource: typeof EventSource,
      });
    })()"""
    dom, _ = await picture.capture(out_path.as_uri(), tmp_path / "profile", size=(390, 844), wait=check_js)
    got = json.loads(html.unescape(re.search(r'data-preview-check="([^"]*)"', dom)[1]))
    assert got["drive"] == "Sample review" and got["offlineAttr"] is None
    assert "Explains the synthetic lane trial with lane notes and <b>literal</b>." == got["customText"]
    assert got["customHtmlHasBoldTag"] is False and "page-dec-99" not in got["customText"]
    assert got["glanceWhy"] == "Express cutoff closes first."
    assert got["sandbox"] == "allow-scripts" and got["kitState"] == "ready" and got["kitError"] == ""
    assert "preview only — not sent" in got["savedBanner"] and "Undid" in got["undoneBanner"]
    assert got["blockedStatus"] == 403 and got["hasEventSource"] == "undefined"
