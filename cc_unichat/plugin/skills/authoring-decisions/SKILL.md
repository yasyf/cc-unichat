---
name: authoring-decisions
description: Decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** declare facts in one folded `"Where the numbers come from"` table (`Measure`, `Value`, `Source`). Shown numbers come from it or compute from it + reader inputs; never round a figure in a way that changes it ($2.50 is not $3); a claim about how often something happens needs its source like any number; between known points, show nearest known point and say so (never infer a rate from one example); outside trial, never repeat non-recomputed figures. `lint.py`, `ccu check page`, `ccu page` refuse unlisted visible/code numbers.

## Card
Write first; one record drives card/page (same title/labels). Card buttons pick (one tap saves; never assume position).
- **Title & story:** `?` question; `story`/`text` <=40 words (what happened, why it matters).
- **Visual:** include a card `visual` block (`arch`/`mermaid`/`chart`/`compare`/`dot`/`code:<lang>`, nonblank `source` and `caption`) that Slack draws, or pass `--no-visual "<reason>"` to `lint.py` and `ccu page`.
- **Options:** all real options (recommended first, tradeoffs after, no cap, <=4-word labels); `recommended` names #1 + one-line `reason` in `options` only; applet shows `"Recommended"` `Badge` only.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Lead with the choice: `summary`, `glance`, interactive applet (`custom` with nonblank `code` or unfolded multi-story `diagram` `arch`, or pass `--no-applet "<reason>"` to `lint.py`, `ccu check page`, and `ccu page` when no interactive trial fits), `risk`, folded evidence (`fold: true`; `custom` never folds; no `options`/choices table):
- **Distinct pictures:** local action (reorder, vary input, toggle boundary); show today beside each consequence and where options win/fail.
- **Truthful model:** derive picture/labels/outcomes/costs from facts + state; supported inputs only; label assumptions; keep bounds (`<=`), qualifiers ("about"/"estimated"), exceptions.
- **Controls & state:** static `<button data-option="<label>">` in `html` (card order, 2-3 visible, rest in `<details>` + count; label alone) before one `aria-live` result (`lint.py`). One state redraws, keeps settings; add controls only if they change picture.
- **Shared UI (`kit.ui`):** frozen `cc-ui` bundle (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, returns unmount), `h`, `Fragment`, `use{State,Effect,Memo}`, `Button`, `Badge`, `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`, and `compare` (`cc-ui/compare`: `mount(host, spec, opts)`, `validate`, `createState`, `narrow`, `resolveComparison`, `reduceState`, `getActiveDifferences`, `STYLES`). Mount `kit.ui.mount("#result", h(Card, null, ...))` keeping `data-option`/`aria-pressed`/`aria-live`; custom HTML/SVG for picture only, no `.kit-btn`/`.kit-card`.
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
- **Layout & isolation:** `min-height` (no fixed `height` + `overflow:hidden`) fits unclipped at `390px`; draw on load, set `data-opened-ms`. No external imports/network/links/`fetch`/`import()` or host actions (`kit.{answer,answers,ask,open,model}`, `data-kit-answer`, `postMessage`).

## Say each thing once
Each fact once (table: facts, applet: behavior, `risk`: what overturns pick); no internal IDs/paths/code names. Edit one field: `ccu decide ASK JSON_VALUE --correct DECISION --field /blocks/1/text` (JSON Pointer), never replace; answered pages stay; new question = new decision.

## Check, review & send
1. Pack & check (`pack.py` inlines `applet/applet.{html,css,js}`):
   `python3 pack.py <dir> && python3 lint.py <dir>/card.json <dir>/page.json`
   `cd <dir> && ccu check decide - < card.json && ccu check page --page page-dec-0 - < page.json`
2. **Review before posting:** author -> existing independent reviewer (no new reviewer/tools) reads rendered phone (`390px`) + desktop options against supplied facts & list ("any figure not from these?"): readable text/pictures, usable `kit.ui` controls, unclipped verdicts, first use updates picture/state, changed-fact check keeps bounds/assumptions/exceptions. If failed, give prior card/page + findings to same role/model author for **at most one correction**, then same role/model reviewer checks again; if still failing, **do not post**.
3. Post if passed: `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>`.

[examples/receipt/](examples/receipt/): legacy layout only (use `kit.ui`).
