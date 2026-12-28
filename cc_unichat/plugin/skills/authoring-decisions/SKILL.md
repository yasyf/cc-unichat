---
name: authoring-decisions
description: Builds a decision card and page applet so the owner tries every option before picking on the card's buttons. Use when drafting/sending with `ccu decide`, writing/revising `page-<decision>` via `ccu page`, or putting a choice to the owner.
---

# Authoring a decision

1. **Ground every number (first rule):** every number shown is a supplied fact or calculated from those facts in code driven by reader inputs. Between known points, show the nearest known point and say so; never infer a rate from one example. Outside the interaction, never repeat a figure that is not recomputed. Add a folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`) listing each displayed number with its input fact(s) or derivation; `lint.py`, `ccu check page`, and `ccu page` list them and refuse unsourced decision pages before posting.

One record drives card and page; owner picks on card buttons only (one tap saves; never assume position).

## Card

Write first; page reuses title and labels verbatim.

- **Title:** `?` question. **Story:** one `story`/`text` block, ≤40 words (what happened, why it matters).
- **Options:** all real options, recommended first then ranked tradeoffs, no cap; labels ≤4 words. `recommended` names option 1 with one-line `reason` in `options` only; applet shows only a "Recommended" badge.
- **Table:** option labels in card order (col 1) and differing facts.

## Page and trial

Order: `summary`, `glance`, one `custom` applet, `risk`, folds (no `options` or second choices table). Build for **this decision**, not a template/slideshow:

- **Distinct pictures:** safe local action (reorder items, vary supported input, toggle boundary). Show today beside each option and its distinctive consequence, including where alternatives win/fail.
- **One truthful model:** store named facts once; derive outcome, picture, highlights, labels, narrative, costs from them and state. Supported inputs only; label assumptions and keep bounds (`≤`), qualifiers ("about", "estimated"), exceptions at point of use.
- **Controls & state:** static `<button data-option="<label>">` in `html` in card order (2-3 visible, rest in `<details>` with count; label alone). One state object: each control updates its field, redraws from state, keeps prior settings; add a control only if it visibly changes initial picture.
- **Layout & frame:** one `aria-live` result right after controls (`min-height`, never fixed `height` + `overflow: hidden`) so controls, picture, verdicts stay unclipped at `390px`. Frame primitives only (`kit.{patch,esc,prose,ring,time}`; `.kit-{btn,btn.primary,card,ring}`; `--{ink,ink-2,muted,line,panel,accent,accent-soft,good,warn,bad}`). No network/imports/links. Draw on first run; set `data-opened-ms`.
- **No answer path:** never call `kit.{answer,answers,ask,open}`, `data-kit-answer`, or `postMessage`.

## Say each thing once

Put each fact once (table: numbers, applet: behavior, `risk`: what overturns pick); omit internal IDs, paths, code names. While open, fix one field via `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), no whole-card replace; once answered, page stays and a new question gets a new decision.

## Check, then send

From skill dir (`pack.py` inlines `applet/applet.{html,css,js}`):

```bash
python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json
cd <dir> && ccu check decide - < card.json && ccu check page - < page.json
ccu decide <ask> "$(cat card.json)"
ccu page <lane> "$(cat page.json)" --page page-<decision>
```

Check phone (`390px`) and desktop before sending:
1. Readable text/pictures, usable controls, unclipped verdicts/warnings; first use changes picture and keeps state.
2. **Changed-fact check:** flip a fact independently; verify applet outputs and supporting blocks update (or omit non-recomputed figures) with bounds, assumptions, exceptions intact.

[examples/receipt/](examples/receipt/): frame mechanics only; never copy scenario/numbers.
