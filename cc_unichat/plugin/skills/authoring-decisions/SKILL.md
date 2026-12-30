---
name: authoring-decisions
description: Decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number:** declare facts in one folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`). Shown/code numbers come from it or compute from it + inputs; never round away differences ($2.50 != $3); source frequency claims; between known points show the nearest and say so (never infer a rate from one point); don't repeat non-recomputed figures outside trial. `lint.py`/`ccu check page`/`ccu page` refuse unlisted numbers.

## Card
Write first; one record drives card/page (same title/labels). Card buttons pick (one tap saves; never assume position).
- **Title & story:** `?` question; `story`/`text` <=40 words (what happened, why it matters).
- **Options:** all real options (recommended first, tradeoffs after, no cap, <=4-word labels); `recommended` names #1 + one-line `reason` in `options` only; applet shows `"Recommended"` `Badge` only.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Lead with the choice: `summary`, `glance`, interactive applet (`custom` with nonblank `code` or unfolded multi-story `diagram` `arch`), `risk`, folded evidence (`fold: true`; `custom` never folds; no `options`/choices table):
- **Distinct pictures:** local action (reorder, vary input, toggle boundary); show today beside each consequence and where options win/fail.
- **Truthful model:** derive picture/labels/outcomes/costs from facts + state; supported inputs only; label assumptions; keep bounds (`<=`), qualifiers ("about"/"estimated"), exceptions.
- **Controls & state:** static `<button data-option="<label>">` in `html` (card order, 2-3 visible, rest in `<details>` + count; label alone) before one `aria-live` result (`lint.py`). One state redraws, keeps settings; add controls only if they change picture.
- **Shared UI (`kit.ui`):** frozen `cc-ui`/shadcn bundle (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, returns unmount), `h`, `Fragment`, `use{State,Effect,Memo}`, `Button`, `Badge`, `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`. Mount `kit.ui.mount("#result", h(Card, null, ...))` keeping `data-option`/`aria-pressed`/`aria-live`; custom HTML/SVG for picture only, no `.kit-btn`/`.kit-card`.
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow:hidden`) fits unclipped at `390px`; draw on load, set `data-opened-ms`. No external imports/network/links/`fetch`/`import()` or host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Each fact once (table: facts, applet: behavior, `risk`: what overturns pick); no internal IDs/paths/code names. Edit one field: `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text`, never replace; answered pages stay; new question = new decision.

## Check, review & send
1. Pack & check (`pack.py` inlines `applet/applet.{html,css,js}`):
   `python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json`
   `cd <dir> && ccu check decide - < card.json && ccu check page - --page page-dec-0 < page.json`
   If no interactive trial fits, pass `--no-applet "<reason>"` to `lint.py`, `ccu check page` and `ccu page`.
2. **Review:** existing independent reviewer checks phone (`390px`) + desktop options against supplied facts ("any unsourced figure?"): readable text/pictures, usable `kit.ui` controls, unclipped verdicts, first action updates state, changed-fact check keeps bounds/assumptions/exceptions. On failure, same author gets **at most one correction**, then re-review; if still failing, **do not post**.
3. Post: `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>`.

[examples/receipt/](examples/receipt/): legacy layout only (use `kit.ui`).
