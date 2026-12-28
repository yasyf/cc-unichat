---
name: authoring-decisions
description: Builds a decision card and page applet so the owner tries every option before picking on the card's buttons. Use when drafting/sending with `ccu decide`, writing/revising `page-<decision>` via `ccu page`, or putting a choice to the owner.
---

# Authoring a decision

Build card and page from one record. The page lets the owner try options safely before picking on the card's native buttons (one tap saves; never assume position).

## The card

Write the card first; the page reuses its title and labels.

- **Title:** question ending in `?`.
- **Story first:** one `story`/`text` block, ≤40 words: what happened and why it matters.
- **Options:** all real options, recommended first then ranked tradeoffs, no cap; labels ≤4 words, verbatim everywhere.
- **Verdict:** `recommended` names option 1 with a one-line `reason` in `options` only; applet shows only a "Recommended" badge.
- **Table:** option labels in card order (col 1) and differing facts.

## The page and trial

Order: `summary`, `glance`, one `custom` applet, `risk`, folds (no `options` or second choices table). Build for **this decision**, not a template/slideshow:

- **Real trial, distinct pictures:** offer a safe local action (reorder items, vary a supported input, toggle a boundary). Show today beside each option; show each option's distinctive consequence in its own picture, including where alternatives win or fail.
- **One truthful model:** store named facts once; derive outcome, picture, highlights, labels, narrative, and costs from them and state (no hard-coded parallel numbers/prose). Use only supported inputs; never infer a rate from one example; label assumptions and preserve bounds (`≤`), qualifiers ("about", "estimated"), and exceptions at point of use.
- **Controls & state:** static `<button data-option="<label>">` in `html` in card order (2-3 visible, extras in one `<details>` with count; label alone). One state object: each control updates its field, redraws from whole state, and keeps prior settings. Add a control only if it visibly changes the initial picture.
- **Layout & frame:** one `aria-live` result right after controls using `min-height` (never fixed `height` + `overflow: hidden`) so controls, picture, and verdicts stay unclipped at `390px`. Use only frame primitives (`kit.{patch,esc,prose,ring,time}`; `.kit-{btn,btn.primary,card,ring}`; `--{ink,ink-2,muted,line,panel,accent,accent-soft,good,warn,bad}`). No network, imports, or links. Draw on first run; set `data-opened-ms`.
- **No answer path:** never call `kit.{answer,answers,ask,open}`, `data-kit-answer`, or `postMessage`.

## Say each thing once

Put each fact once (table for numbers, applet for behavior, `risk` for what overturns the pick) and avoid duplicate numbers in supporting blocks. Omit internal IDs, paths, and code names. While open, correct one field only with `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), no whole-card replace; once answered, the page stays as the outcome and a new question gets a new decision.

## Check, then send

In this skill's dir, run `pack.py` (inlines `applet/applet.{html,css,js}`) and `lint.py`:

```bash
python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json
cd <dir> && ccu check decide - < card.json && ccu check page - < page.json
ccu decide <ask> "$(cat card.json)"
ccu page <lane> "$(cat page.json)" --page page-<decision>
```

Check phone (`390px`) and desktop before sending:
1. Readability and usable controls on phone: legible text/pictures, unclipped verdicts/warnings beside controls; first use visibly changes the picture and keeps state.
2. **Changed-fact check:** change an underlying fact independently of controls so the result flips; verify applet outputs and supporting blocks update (or omit duplicate numbers) with bounds, assumptions, and exceptions intact.

[examples/receipt/](examples/receipt/) is for frame mechanics only; never copy its scenario or numbers.
