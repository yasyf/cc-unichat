---
name: authoring-decisions
description: Decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** declare facts in one folded `"Where the numbers come from"` table (`{"kind": "table", "fold": true, "title": "Where the numbers come from", "columns": ["Measure", "Value", "Source"], "rows": [...]}`). Shown numbers come from it or compute from it + reader inputs; never round a figure in a way that changes it ($2.50 is not $3); a claim about how often something happens needs its source like any number; between known points, show nearest known point and say so (never infer a rate from one example); outside trial, never repeat non-recomputed figures. `lint.py`, `ccu check page`, and `ccu page` refuse unlisted visible numbers and bare numeric literals in `code` (CSS in `css` is not number-audited, but never fabricate visual scales or percentages in CSS either). Write a distinct `Source` cell per row (or short <=4-word label): `lint.py` rejects any repeated 5+-word sentence anywhere across `card` and `page`, including table cells.
2. **Truthful facts, narrow drawings & phone comparisons:** State every cost and risk from the source, including the price difference. Never turn a forecast into a promise or add uncertainty the source doesn’t have. Prefer a narrow top-to-bottom drawing. At `390px` check it fits with no arrow crossing another outcome’s label, wide comparisons become stacked labeled rows (never sideways-scrolling tables), and tapping an option keeps its selected picture and consequence in view at both `390px` and desktop with any option list open or closed.

## Card
Write first; one record drives card/page (same title/labels). Card buttons pick (one tap saves). Use position-neutral wording (`"pick on the card"` / `"use the answer buttons"`, never `"above"` or `"below"`—Slack and the dashboard place answer controls differently).
- **Title & story:** `?` question; `story` (`{"kind": "story", "happened", "matters"}`) or `text` <=40 words (lead with the main constraint, what happened, why it matters).
- **Card picture (`visual`):** include a meaningful `visual` block (`mermaid`, `arch`, `dot`, `chart`, `compare`, or `code:<lang>`) with nonblank `source` and a one-line `caption` so Slack gets a drawing too (use `flowchart TD` for mermaid); do not repeat card table figures in the drawing. Only when no drawing fits, pass `--no-visual "<reason>"` to `lint.py` and `ccu page`.
- **Options:** all real options (recommended first, tradeoffs after, no cap, <=4-word labels); keep entries label-only (`{"label": "..."}`) so table figures do not repeat on answer buttons; `recommended` names #1 + one-line `reason` in `options` only; applet shows `"Recommended"` `Badge` only (never duplicate `<small>Recommended</small>` on option buttons).
- **Table:** card-order labels (col 1) + differing facts (including every cost and price difference), compact enough to fit at `390px` without horizontal scrolling or clipping; if a comparison needs more columns, move the detail into the trial as phone-stacked labeled rows rather than a wide table.

## Page and trial
Start from [examples/picture/](examples/picture/) (`card.json`, `page.json` with `custom` placeholder, `applet/applet.{html,css,js}`). Lead with the choice: `summary`, `glance` (`{"tone": "plain"|"info"|"good"|"warn"|"bad", "status", "next"}`, optional `changed`), interactive trial (`custom` with nonblank `code`, or an unfolded multi-story `diagram` `arch`; pass `--no-applet "<reason>"` to `lint.py`, `ccu check page`, and `ccu page` only when no interactive trial fits; keep `custom` unfolded), `risk`, folded source table (no `options` block or duplicate choices table):
- **Valid `risk` block:** required `text`, optional `title` and `tone` (`"warn"` or `"bad"` only; no `items` field, which fails schema and causes the dashboard to drop the block):
  ```json
  {"kind": "risk", "tone": "warn", "title": "What would change this", "text": "If rental delivery cannot arrive early enough to finish before 12:00, Rent press misses the cutoff too; if the helper confirms before booking, Split shift avoids the rental fee."}
  ```
- **Fixed constraints vs unknowns:** treat fixed facts (deadlines, required volume, fixed limits) as fixed—never add a toggle to relax a fixed constraint. Add controls only for genuine unknowns stated in the facts or supported boundary checks. When an unknown blocks an option, show no finish and never invent a start time, late finish, fallback path, or `$0` cost; keep `reason`, badges, outcomes, and `risk` conditional only on dependencies the source leaves unconfirmed.
- **Honest, phone-readable pictures (`390px`):** show each option's consequence under the current state without repeating the card table's static figures. Without a sourced start time or numeric scale, use unscaled ordered milestones/markers rather than fabricated CSS bar widths or numeric SVG geometry—keeping JS `code` free of ungrounded numbers (use keyed objects / `.find()` instead of numeric indices) and keeping lines off text. Keep every label, group caption, and badge `>=12px` (set explicit `font-size: 12px` on `[data-slot="badge"]` since the trial root is `14px`, making `text-xs` render at `10.5px`), and use valid CSS declarations (`font-family`/`font-size`/`font-weight`/`line-height` separately—never `inherit` inside `font:` shorthand).
- **Wide comparisons & viewport fit (`390px` & desktop):** render wide comparisons as **stacked labeled rows on phones (`390px`)**, never sideways-scrolling tables (`overflow-x: auto` or wide multi-column `<table>`); switch to multi-column grids only at wider breakpoints (as in [examples/picture/](examples/picture/) `.markers` and `kit.ui.compare`). Put the selected option's consequence and picture together inside the top-level `aria-live` `#result` directly after compact wrapping controls (and before any secondary comparison list), and keep expanded `<details>` option buttons compact/wrapping (never full-width stacked tall rows) so tapping any option keeps **both the selected picture and its consequence in view** at `390x844` and `1280x800` whether the option list is open or closed.
- **Controls & top-level HTML (`lint.py`):** put top-level control element(s) or control-bearing group(s) (`<div role="group">` with a **visible caption** on every group, including toggles) **directly at the top level with no enclosing root wrapper**, immediately followed by **one** top-level `aria-live` result element (e.g. `aria-live="polite"`, no prose/heading sibling between them). Keep static `<button type="button" data-option="<label>" aria-pressed="...">` in `html` (card order, 2–3 visible, rest in `<details><summary>N more option(s)</summary>...</details>`; button text = label alone). One state redraws and keeps settings across clicks.
- **Shared UI (`kit.ui`):** synchronous global `window.kit` exposing `cc-ui` pieces plus the dashboard's `Badge` (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, flushes synchronously, returns unmount), `h`, `Fragment`, `use{State,Effect,Memo}`, `Button` (`variant`: `"default"|"outline"|"secondary"|"destructive"|"ghost"|"link"`, `size`: `"default"|"sm"|"xs"|"lg"|"icon"`), `Badge` (`variant`: `"default"|"secondary"|"destructive"|"outline"`), `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`, and `compare` (`cc-ui/compare`: `mount(host, spec, opts)`, `validate`, `createState`, `narrow`, `resolveComparison`, `reduceState`, `getActiveDifferences`, `STYLES`).
  - **Avoid `CardAction` squeeze on phone:** `CardHeader` switches to a two-column grid (`1fr auto`) whenever `CardAction` is present, squeezing titles/outcomes to 1–2 words per line at `390px`. Put badges in a wrapping flex row inside `CardHeader` (no `CardAction`), and render outcome text + picture full-width inside `CardContent`.
  - **Working `kit.ui` picture starter:** copy [examples/picture/](examples/picture/) (`pack.py` expects an existing `{"kind": "custom", "title": "..."}` block in `page.json` to inline `applet/applet.{html,css,js}`).
  - **Compare piece (`kit.ui.compare`):** keep top-level `<button data-option="<label>">` controls (card order) and one `aria-live` result directly before the compare host (Shadow DOM, non-submitting practice; answers happen on the card):
    ```html
    <button type="button" data-option="Option A" aria-pressed="true">Option A</button>
    <button type="button" data-option="Option B" aria-pressed="false">Option B</button>
    <p id="result" aria-live="polite"></p>
    <div id="compare"></div>
    ```
    ```js
    const options = [
      { id: "opt-a", label: "Option A", traits: { mode: "safe" }, consequences: { latency: "20 ms" } },
      { id: "opt-b", label: "Option B", traits: { mode: "fast" }, consequences: { latency: "8 ms" } },
    ];
    const out = document.getElementById("result");
    const show = (opt) => {
      out.textContent = `${opt.label}: ${opt.consequences.latency} latency`;
      for (const b of document.querySelectorAll("[data-option]")) b.setAttribute("aria-pressed", String(b.dataset.option === opt.label));
    };
    const cmp = kit.ui.compare.mount(document.getElementById("compare"), {
      recommendedId: "opt-a",
      differences: [{ id: "mode", label: "Mode", values: [{ value: "safe", label: "Safe" }, { value: "fast", label: "Fast" }] }],
      consequences: [{ id: "latency", label: "Latency" }],
      options,
    }, { onCompare: (res) => show(res.compared) });
    for (const b of document.querySelectorAll("[data-option]")) b.addEventListener("click", () => {
      const opt = options.find((o) => o.label === b.dataset.option);
      if (!opt) return;
      show(opt);
      cmp.setState({ comparedId: opt.id });
    });
    show(options.find((o) => o.id === "opt-a"));
    document.documentElement.dataset.openedMs = String(Math.round(performance.now()));
    ```
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow:hidden`) fits unclipped at `390px`; draw on load, set `document.documentElement.dataset.openedMs = String(Math.round(performance.now()))`. No `.kit-btn`/`.kit-card`, no external imports/network/links/`fetch`/`import()` or host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Each fact once (table: facts, applet: behavior, `risk`: what overturns pick); no internal IDs/paths/code names (`dec-N`, `snake_case`, file paths, backticks). Edit one field: `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), never replace; answered pages stay; new question = new decision.

## Offline draft preflight, review & send
Run this **offline draft preflight** on `<dir>` before review or posting (validates only the draft files—no daemon, no publishing, and separate from repo test/lint suites):
1. **Pack** (`pack.py` inlines `applet/applet.{html,css,js}` into `page.json`'s first `custom` block placeholder):
   `python3 pack.py <dir>`
2. **Draft validator** (checks card/page parity, top-level HTML order, `data-option` buttons, unsourced visible/code numbers, internal names, verdict-in-prose, and duplicate 5+-word sentences):
   `python3 lint.py <dir>/card.json <dir>/page.json`
3. **Offline card & page schema checks** (no daemon or send):
   - Card: `ccu check decide - < <dir>/card.json`
   - Page: `ccu check page --page page-dec-0 - < <dir>/page.json` (add `--no-applet "<reason>"` on `lint.py`, `ccu check page`, and `ccu page` when no interactive trial fits). It has no card, so it reports the card visual as `unchecked`; `lint.py` checks it (add `--no-visual "<reason>"` on `lint.py` and `ccu page` when no drawing fits).
4. **Phone (`390px`) & desktop offline render and visual inspection:** run from the `cc-unichat` repo root on Linux/CI (no live data, sends, or Chrome on owner's Mac). **Prerequisites:** `uv`, Playwright (`uv run --with playwright`), Playwright's bundled Chromium (`playwright install chromium`), packed `<dir>/card.json` + `<dir>/page.json` (with a `custom` block), and `dashboard/dist/{app.js,styles.css}` (without `dashboard/dist/`, the loopback server 404s `/app.js` and Playwright times out at 15s with exit code 1—populate with `mkdir -p dashboard/dist && cp cc_unichat/dashboard/{app.js,styles.css} dashboard/dist/` or `(cd dashboard && bun install --frozen-lockfile && bun run build)`).
   - **Self-contained offline `preview.html` (no server, inert answers, real dashboard + `kit.ui`):** `python3 scripts/preview_decision.py --card <dir>/card.json --page <dir>/page.json --out <dir>/preview.html` inlines the built dashboard (`dashboard/dist/` or tracked `cc_unichat/dashboard/`) and styles with a small inline `fetch` stub supplying the draft data and invented surroundings to the actual dashboard app under strict offline CSP (zero external requests, real answers, or secrets); open `file://<dir>/preview.html` directly for offline visual inspection.
   - **Automated loopback check (JSON only, no screenshots):** `uv run --with playwright python scripts/eval_dashboard.py --samples 1 --skip-base-flows --card <dir>/card.json --page <dir>/page.json --out /tmp/eval.json` requires Playwright's bundled Chromium (`playwright install chromium`) with default isolation unchanged, records the actual browser build, and renders the real dashboard + `kit.ui` on `127.0.0.1` at `390x844` and `1280x800`, asserting zero errors, eager trial readiness, a state-changing non-submitting trial tap at phone size (click on desktop), and one ID-only native receipt. It takes **no screenshots** and does not inspect layout, overflow, or label crossings—never claim visual inspection from it alone.
   - **Actual visual inspection:** serve the draft on the same loopback server (`scripts/check_dashboard.py` `SyntheticStore`/`_make_server` + `scripts/eval_dashboard.py` `build_decision_from_card_page`/`build_eval_drives`), capture viewport and full-page PNGs (`full_page=False` after tapping and `full_page=True`) at `390x844` and `1280x800` across every option and toggle inside `iframe.pb-custom-frame` with any option list (`<details>`) both closed and open (checking `scrollWidth <= innerWidth` and no sideways-scrolling table), and open those PNGs against rule 2 and the supplied facts/number list ("any figure not from these?"): readable text/pictures (`>=12px`, honest geometry, no `CardAction` squeeze, drawing fits at `390px` with no arrow crossing another outcome's label, wide comparisons stacked as labeled rows on phones), visible group captions, usable `kit.ui` controls, selected picture and consequence both visible in view after tapping (list open or closed, phone and desktop) with no clipping/hidden/offscreen elements, first use updates picture/state, and fixed constraints/bounds/assumptions/exceptions kept.
5. **Review before posting:** author -> existing independent reviewer (no new reviewer/tools) runs the same phone (`390x844`) + desktop (`1280x800`) inspection.
   - **Rendered layout defect (clipping, hidden, or offscreen):** send the writer the rendered picture (screenshot) and the offending element/viewport; the writer fixes **layout only** (no wording/fact changes) and rerenders & re-checks **both widths** (`390px` and desktop). Keep this layout-only fix separate from the single wording correction.
   - **Wording/content defect:** give prior card/page + findings to the same role/model author for **at most one wording correction**, then the same role/model reviewer checks again; if still failing, **do not post**.
6. **Post if passed:** `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>`.

Examples: [examples/picture/](examples/picture/) (current `kit.ui` starter); [examples/receipt/](examples/receipt/) (legacy layout only).
