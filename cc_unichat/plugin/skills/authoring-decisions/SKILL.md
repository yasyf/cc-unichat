---
name: authoring-decisions
description: Builds a decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** declare facts in one folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`). Shown numbers come from it or compute from it + reader inputs; between known points, show nearest known point and say so (never infer a rate from one example); outside trial, never repeat non-recomputed figures. `lint.py`, `ccu check page`, `ccu page` refuse visible literals and code numbers outside that list.

## Card
Write first; one record drives card/page (same title/labels). Pick via card buttons only (one tap saves; never assume position).
- **Title & story:** `?` question; one `story`/`text` <=40 words (what happened, why it matters).
- **Options:** all real options (recommended first, tradeoffs after, no cap, <=4-word labels); `recommended` names option 1 + one-line `reason` in `options` only; applet shows `"Recommended"` `Badge` only.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Order: `summary`, `glance`, custom applet, `risk`, folds (no `options`/choices table):
- **Distinct pictures:** safe local action (reorder, vary input, toggle boundary); show today beside each consequence and where alternatives win/fail.
- **Truthful model:** derive picture/labels/outcomes/costs from facts list + state; supported inputs only; label assumptions; keep bounds (`<=`), qualifiers ("about"/"estimated"), exceptions.
- **Controls & state:** static `<button data-option="<label>">` in `html` (card order, 2-3 visible, rest in `<details>` + count; label alone) before one `aria-live` result host (`lint.py`). One state redraws, keeps settings; add controls only if they change initial picture.
- **Shared UI (`kit.ui`):** frozen `kit.ui` bundles `cc-ui`/shadcn controls + styles (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, returns unmount), `h` (`createElement`), `Fragment`, `use{State,Effect,Memo}`, `Button`, `Badge`, `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`. Mount (`kit.ui.mount("#result", h(Card, null, ...))`) keeping `data-option`/`aria-pressed`/`aria-live`; custom HTML/SVG for picture only, no `.kit-btn`/`.kit-card`.
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow: hidden`) to fit unclipped at `390px`; draw on load, set `data-opened-ms`. No external imports/network/links/`fetch`/`import()` or host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Each fact once (table: facts, applet: behavior, `risk`: what overturns pick); no internal IDs/paths/code names. Edit one field via `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), never replace; answered pages stay; new questions need new decisions.

## Check, review & send
1. Pack & check (`pack.py` inlines `applet/applet.{html,css,js}`):
   `python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json`
   `cd <dir> && ccu check decide - < card.json && ccu check page - < page.json`
2. **Pre-publication review:** before posting, existing independent reviewer (no new reviewer/tools) reads rendered phone (`390px`) + desktop options against supplied facts & list ("any figure not from these?"): readable text/pictures, usable `kit.ui` controls, unclipped verdicts, first use updates picture/state, changed-fact check keeps bounds/assumptions/exceptions. If failed, give prior card/page + findings to same role/model author for **one correction** and same role/model reviewer rechecks; if still failing, **do not post**.
3. Post once review passes: `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>`.

[examples/receipt/](examples/receipt/): layout only (legacy; use `kit.ui`).
