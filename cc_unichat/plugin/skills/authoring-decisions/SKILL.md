---
name: authoring-decisions
description: Builds a decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** every shown number is a supplied fact or computed in code from them + reader inputs. Between known points, show the nearest known point and say so; never infer a rate from one example. Outside the trial, never repeat non-recomputed figures. Add a folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`) listing each number's fact(s)/derivation; `lint.py`, `ccu check page`, `ccu page` list them & reject unsourced pages.

## Card
Write first; one record drives card/page (same title/labels). Pick on card buttons only (one tap saves; never assume position).

- **Title & story:** `?` question; one `story`/`text` block ≤40 words (what happened, why it matters).
- **Options:** all real options (recommended first, then tradeoffs, no cap; ≤4-word labels); `recommended` names option 1 + one-line `reason` in `options` only; applet shows only a "Recommended" `Badge`.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Order: `summary`, `glance`, one `custom` applet, `risk`, folds (no `options`/choices table). Build for **this decision**, not a template:

- **Distinct pictures:** safe local action (reorder, vary input, toggle boundary); show today beside each option's distinctive consequence, including where alternatives win/fail.
- **Truthful model:** store facts once; derive picture, labels, outcomes, costs from them + state. Supported inputs only; label assumptions; keep bounds (`≤`), qualifiers ("about"/"estimated"), exceptions in place.
- **Controls & state:** keep static `<button data-option="<label>">` in `html` (card order, 2-3 visible, rest in `<details>` + count; label alone) before one `aria-live` result host (`lint.py`). One state object updates, redraws, keeps settings; add controls only if they change initial picture.
- **Shared UI (`kit.ui`):** frozen `kit.ui` bundles `cc-ui`/shadcn controls + styles (plain JS, no JSX): `mount(target, view)` (selector/`Element`, sets `data-trial-ui`, reuses root, returns unmount), `h` (`createElement`), `Fragment`, `use{State,Effect,Memo}`, `Button`, `Badge`, `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`. Mount (`kit.ui.mount("#result", h(Card, null, ...))` or component), keeping `data-option`/`aria-pressed`/`aria-live`. Custom HTML/SVG for picture only; no lookalike controls (`.kit-btn`/`.kit-card`).
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow: hidden`) so UI fits unclipped at `390px`; draw on load, set `data-opened-ms`. No external imports/network/links/`fetch`/`import()`. No host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Put each fact once (table: numbers, applet: behavior, `risk`: what overturns pick); omit internal IDs, paths, code names. While open, fix one field via `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), never replace card; once answered, page stays; new questions get new decisions.

## Check & send
From skill dir (`pack.py` inlines `applet/applet.{html,css,js}`):

```bash
python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json
cd <dir> && ccu check decide - < card.json && ccu check page - < page.json
ccu decide <ask> "$(cat card.json)"
ccu page <lane> "$(cat page.json)" --page page-<decision>
```

Check `390px` & desktop: (1) readable text/pictures, usable `kit.ui` controls, unclipped verdicts; first use changes picture, keeps state; (2) **changed-fact check:** flip a fact, confirm applet + supporting blocks update (or omit non-recomputed figures) with bounds, assumptions, exceptions intact.

[examples/receipt/](examples/receipt/): lint/pack layout only (legacy; use `kit.ui`, never copy data).
