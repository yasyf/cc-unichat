---
name: authoring-decisions
description: Builds a decision for the owner as a card plus a page whose applet lets him try every option before he picks on the card's own buttons. Use whenever you draft or send a card with `ccu decide`, write or revise a `page-<decision>` with `ccu page`, or put any choice to the owner on any drive.
---

# Authoring a decision

Build the card and the page from one record so their words never drift. The page lets the owner try each option safely before answering on the card's native buttons, where one tap saves at once; never assume or point to a fixed position for those buttons.

## The card

Write the card first; the page reuses its exact labels.

- **Title:** the question, ending in `?` (identical on the page).
- **Story first:** one `story` block (or single `text` line) of at most 40 words stating what happened and why the pick matters now.
- **Every real option, best first:** recommended first, then ranked tradeoffs, with no cap. Keep the best two or three in view and the rest one tap away.
- **One label per choice:** four words or fewer, used verbatim on buttons, table column 1, applet controls, and prose.
- **Verdict:** `recommended` names the first option with a one-line `reason` inside the `options` block only; the applet marks it only with a "Recommended" badge.
- **Table:** one table listing option labels in card order in column 1, with differing facts in the other columns.

## The page and trial

Order: `summary`, `glance`, one `custom` applet, `risk`, then folds. Omit any `options` block or second table of choices.

Design the applet around **this decision**, not a cloned template or canned slideshow:

- **Choose a real trial:** let the reader actually perform the relevant safe local action (reordering items, adjusting a parameter or limit, toggling a boundary case) without submitting. Never build a clickable-looking mock action that only steps through slides.
- **Show today vs. alternatives:** show current behavior alongside each option, including where an alternative wins or fails.
- **Derive everything from one model:** store the decision's named facts in one place, compute the outcome from those facts and the current state, and derive the picture, result, highlights, labels, narrative, and costs from that calculated outcome. Never hard-code parallel prose, amounts, highlights, or verdicts that contradict a changed input or reordered list.
- **Qualify at point of use:** keep qualifiers on estimates or examples (e.g., "about", "estimated", "example") and state boundary exceptions right where the number, limit, or rule appears.
- **Controls and state:** static native `<button data-option="<label>">` controls in `html` in card order (best two or three visible, extras in one `<details>` counting them). Keep one state object where each control updates only its own field, redraws from the whole state, and preserves prior settings across switches. Only add a control if changing it visibly changes the picture from the initial state.
- **Layout and pieces:** place one `aria-live` result region directly after the controls using `min-height` (never fixed `height` with `overflow: hidden`) so active controls, picture, and full verdict/warnings stay unclipped at `390px`. Build only on frame primitives (`kit.patch`, `kit.esc`, `kit.prose`, `kit.ring`, `kit.time`; `.kit-btn`, `.kit-btn.primary`, `.kit-card`, `.kit-ring`; `--ink`, `--ink-2`, `--muted`, `--line`, `--panel`, `--accent`, `--accent-soft`, `--good`, `--warn`, `--bad`). No network, imports, or external links. Draw on first run and record `data-opened-ms`.
- **No answer path inside:** never call `kit.answer`, `kit.answers`, `data-kit-answer`, `kit.ask`, `kit.open`, or `postMessage`.

## Say each thing once

Keep every fact in one place: table for numbers, applet for how each option behaves, `risk` for what would overturn the pick. Omit internal IDs, file paths, and code identifiers. While the decision is open, edit only the changed field for a correction—do not redo the rest; once answered, the page stays as the outcome and a new question gets a new decision.

## Check, then send

```bash
python3 pack.py <dir>                                    # inline <dir>/applet/ into <dir>/page.json
python3 lint.py <dir>/card.json <dir>/page.json          # static rules
cd <dir> && ccu check decide - < card.json && ccu check page - < page.json
ccu decide <ask> "$(cat card.json)"
ccu page <lane> "$(cat page.json)" --page page-<decision>
```

Run `pack.py` and `lint.py` from this skill's folder on `applet/applet.{html,css,js}`. Before sending, check the rendered applet at phone (`390px`) and desktop widths:

1. Every control's first interaction visibly changes the picture (not only prose), preserves prior state, and keeps full verdicts and warnings unclipped beside controls.
2. **Changed-input test:** change one important underlying fact independently of the controls (such as reordering items, shifting a limit, or hitting a boundary exception) on a case that changes the result, and verify every dependent output—picture, result, highlights, labels, narrative, and costs—updates to match with qualifiers intact.

Use [examples/receipt/](examples/receipt/) only for **frame mechanics** (`kit.patch`, static option buttons with `<details>` overflow, `aria-live` result, `data-opened-ms`, and `pack.py`/`lint.py` wiring)—its scenario, timeline, and numbers are synthetic hard-coded facts for one example, not a template to copy and swap text into.
