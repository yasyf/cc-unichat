---
name: authoring-decisions
description: Decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** declare facts in one folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`). Shown numbers come from it or compute from it + reader inputs; never round a figure in a way that changes it ($2.50 is not $3); a claim about how often something happens needs its source like any number; between known points, show nearest known point and say so (never infer a rate from one example); outside trial, never repeat non-recomputed figures. `lint.py`, `ccu check page`, `ccu page` refuse unlisted visible/code numbers.

## Card
Write first; one record drives card/page (same title/labels). Lead with the choice; card buttons pick (one tap saves; never assume position). No arbitrary word limits—write as clearly and concisely as the choice needs.
- **Title & story:** `?` question; concise `story`/`text` on what happened and why it matters.
- **Options:** all real options (recommended first, tradeoffs after, no cap, short scannable labels); `recommended` names #1 + one-line `reason` in `options` only; applet shows `"Recommended"` `Badge` only.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Lead with the choice so the owner can immediately try distinct outcomes with a picture per option. Order: `summary`, `glance`, interactive applet, `risk`, folded supporting evidence (`fold: true` on supporting tables, comparisons, code, quotes and number sources; custom blocks do not fold; no `options`/choices table):
- **Interactive requirement:** every decision page requires an interactive applet (`custom` block with nonblank `code`, or an unfolded `diagram` `arch` with multiple `stories`; static `compare`, `before_after`, tables or prose alone are refused) OR a stated nonblank `--no-applet "<reason>"` when no interactive trial genuinely fits.
- **Distinct pictures:** local action (reorder, vary input, toggle boundary); immediately show today beside each option's own picture and consequence, and where options win/fail.
- **Truthful model:** derive picture/labels/outcomes/costs from facts + state; supported inputs only; label assumptions; keep bounds (`<=`), qualifiers ("about"/"estimated"), exceptions.
- **Controls & state:** static `<button data-option="<label>">` in `html` (card order, 2-3 visible, rest in `<details>` + count; label alone) before one `aria-live` result (`lint.py`). One state redraws, keeps settings; add controls only if they change picture.
- **Shared UI (`kit.ui`):** frozen `cc-ui`/shadcn bundle (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, returns unmount), `h`, `Fragment`, `use{State,Effect,Memo}`, `Button`, `Badge`, `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`. Mount `kit.ui.mount("#result", h(Card, null, ...))` keeping `data-option`/`aria-pressed`/`aria-live`; custom HTML/SVG for picture only, no `.kit-btn`/`.kit-card`.
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow:hidden`) fits unclipped at `390px`; draw on load, set `data-opened-ms`. No external imports/network/links/`fetch`/`import()` or host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Each fact once (table: facts, applet: behavior, `risk`: what overturns pick); no internal IDs/paths/code names. Edit one field: `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), never replace; answered pages stay; new question = new decision.

## Check, review & send
1. Pack & check (`pack.py` inlines `applet/applet.{html,css,js}`):
   `python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json`
   `cd <dir> && ccu check decide - < card.json && ccu check page - --page page-dec-0 < page.json`
   (When genuinely exempt, add `--no-applet "<reason>"` to both `ccu check page` and `ccu page`.)
2. **Review before posting:** author -> existing independent reviewer (no new reviewer/tools) reads rendered phone (`390px`) + desktop options against supplied facts & list ("any figure not from these?"): readable text/pictures, usable `kit.ui` controls, unclipped verdicts, first use updates picture/state, changed-fact check keeps bounds/assumptions/exceptions. If failed, give prior card/page + findings to same role/model author for **at most one correction**, then same role/model reviewer checks again; if still failing, **do not post**.
3. Post if passed: `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>` (or add `--no-applet "<reason>"` only when no interactive trial applies).

[examples/receipt/](examples/receipt/): legacy layout only (use `kit.ui`).
