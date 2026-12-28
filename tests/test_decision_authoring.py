from __future__ import annotations

import asyncio
import copy
import html
import importlib.util
import json
import re
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from cc_unichat import picture

SKILL = Path(__file__).parent.parent / "cc_unichat" / "plugin" / "skills" / "authoring-decisions"
EXAMPLE = SKILL / "examples" / "receipt"
CARD = json.loads((EXAMPLE / "card.json").read_text())
PAGE = json.loads((EXAMPLE / "page.json").read_text())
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
  clock.value = "45";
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
