---
name: authoring-decisions
description: Builds a decision for the owner as a card plus a page whose applet lets him try every option before he picks on the card's own buttons. Use whenever you draft or send a card with `ccu decide`, write or revise a `page-<decision>` with `ccu page`, or put any choice to the owner on any drive.
---

# Authoring a decision

The owner answers on the card's buttons, which the dashboard draws at the top of the decision's page; a tap there saves at once and shows that it saved. Everything under them helps him see what each option leads to before he taps. Build the card and the page from one record so their words never drift apart.

## The card

Write the card first. The page reuses its words.

- **Title:** the question, ending in `?`. The page title is the same string.
- **Story first:** open with a `story` block, or one `text` line, of at most 40 words: what happened and why the pick matters now. It sits above the table and the buttons on every width.
- **Every real option, best first:** recommended first, then the rest in the order you rank them. There is no cap. The dashboard and the applet show the best two or three and keep the rest one tap away, so never drop an option to save room.
- **One label per choice:** the label is the option's only name, four words or fewer, used verbatim on the buttons, in the table, on the applet's controls and in every sentence that names it.
- **Verdict:** `recommended` names the first option and a one-line `reason` goes beside it, both in the options block and nowhere else. The applet marks that option only with a "Recommended" badge.
- **Table:** one table whose first column lists the labels in card order. The other columns hold what the options differ on.

## The page

Use this order: `summary`, `glance`, one `custom` applet, `risk`, then folds. Leave out an `options` block and any second table of the choices: the card above already lists them, and a second list goes stale.

The applet is a trial run of the options, never a second way to answer:

- **Controls:** static native buttons in `html`, one per option with `data-option="<label>"` and the label as its whole text, in card order. With more than three options, keep the best two or three in view and the rest in one `<details>` whose summary counts them. Static buttons never redraw, so they keep their place and focus. Add another control only where changing it visibly changes the picture from the initial state — never leave the picture unchanged and update only prose.
- **Each action builds on the last:** keep one state object, let each control change only its own field, and redraw the result from the whole state. Switching the option keeps the view and time he set, and returning to an option shows exactly what it showed before. Match the verdict line, warnings and counts to the current clock and state: never describe an end result or final total beside a smaller current count.
- **Result under its controls:** the controls come first and one `aria-live` result region comes directly after them, reserving height with `min-height` (never fixed `height` with `overflow: hidden`). On a phone width (`390px`), the active control, picture, and full verdict or warning must all show together with no clipped text.
- **One picture per option:** each option draws its own picture of what follows from picking it: a timeline, flow or screen built for this question, not a shared template.
- **Code on cc-ui's pieces:** build only on what the frame already holds, so it opens at once: `kit.patch` (redraws what changed and leaves `<details>` and inputs alone), `kit.esc`, `kit.prose`, `kit.ring`, `kit.time`; the classes `.kit-btn`, `.kit-btn.primary`, `.kit-card` and `.kit-ring`; and the colors `--ink`, `--ink-2`, `--muted`, `--line`, `--panel`, `--accent`, `--accent-soft`, `--good`, `--warn` and `--bad`. The frame has no network: its policy allows only inline script, inline style and `data:` images, so import, fetch and link nothing. Draw on the first run, and keep the example's last line, which records the open time as `data-opened-ms`.
- **No answer path inside:** never use `kit.answer`, `kit.answers`, `data-kit-answer`, `kit.ask`, `kit.open` or `postMessage`. The dashboard drops taps from custom frames, so such a button would look answered and save nothing.

## Say each thing once

Every sentence lives in one place. The card's table holds the numbers, the applet holds what each option leads to, and `risk` holds what would overturn the pick. Leave out internal names such as ids, file paths and code identifiers. Name things by what they do for him.

## After it is posted

Saved facts and answers stay as they were saved. While the decision is open, correct its card with `ccu decide --replace`. Once it is answered, the page records the outcome, and a new question becomes a new decision.

## Check, then send

```bash
python3 pack.py <dir>                                    # inline <dir>/applet/ into <dir>/page.json
python3 lint.py <dir>/card.json <dir>/page.json          # the rules above that code can check
cd <dir> && ccu check decide - < card.json && ccu check page - < page.json   # ccu's parser and limits
ccu decide <ask> "$(cat card.json)"
ccu page <lane> "$(cat page.json)" --page page-<decision>
```

Run `pack.py` and `lint.py` from this skill's folder. Write the applet as readable `applet/applet.html`, `applet.css` and `applet.js`, and let `pack.py` inline them. Before sending, check the rendered applet at phone (`390px`) and desktop widths: every first control tap visibly changes the picture (not only prose), every verdict and count matches the current clock, and the full verdict and any warning stay unclipped beside the controls. [examples/receipt/](examples/receipt/) is a worked example with four options, one of them one tap away, that passes both checks; its test opens it at phone and desktop widths, holds its first draw within 200 ms and checks those rendered invariants across a trial in which each action keeps what came before. It is synthetic, and every name and number in it is invented. Copy its applet and replace the options, pictures and words with your decision's own.
