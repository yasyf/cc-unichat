---
name: authoring-decisions
description: Decision card and isolated trial applet to try every option before picking on the card. Use for `ccu decide`/`ccu page` (`page-<decision>`).
---

# Authoring a decision

1. **Ground every number (first rule):** declare facts in one folded `"Where the numbers come from"` table (`{"kind": "table", "fold": true, "title": "Where the numbers come from", "columns": ["Measure", "Value", "Source"], "rows": [...]}`). Shown numbers come from it or compute from it + reader inputs; never round a figure in a way that changes it ($2.50 is not $3); a claim about how often something happens needs its source like any number; between known points, show nearest known point and say so (never infer a rate from one example); outside trial, never repeat non-recomputed figures. `lint.py`, `ccu check page`, and `ccu page` refuse unlisted visible numbers and bare numeric literals in `code` (CSS in `css` is not number-audited). Write a distinct `Source` cell per row (or short <=4-word label): `lint.py` rejects any repeated 5+-word sentence anywhere across `card` and `page`, including table cells.

## Card
Write first; one record drives card/page (same title/labels). Card buttons pick (one tap saves). Use position-neutral wording (`"pick on the card"` / `"use the answer buttons"`, never `"above"` or `"below"`—Slack and the dashboard place answer controls differently).
- **Title & story:** `?` question; `story` (`{"kind": "story", "happened", "matters"}`) or `text` <=40 words (lead with the main constraint, what happened, why it matters).
- **Options:** all real options (recommended first, tradeoffs after, no cap, <=4-word labels); keep entries label-only (`{"label": "..."}`) when the card table carries differing facts; `recommended` names #1 + one-line `reason` in `options` only (never claim `"guaranteed"` when lead time, availability, or any dependency is unconfirmed); applet shows `"Recommended"` `Badge` only.
- **Table:** card-order labels (col 1) + differing facts.

## Page and trial
Order: `summary`, `glance` (`{"tone": "plain"|"info"|"good"|"warn"|"bad", "status", "next"}`, optional `changed`), `custom` applet (`{"kind": "custom", "title", "html", "css", "code"}`, optional `height` 80–2400; never `fold: true`), `risk`, folded source table (no `options` block or duplicate choices table):
- **Valid `risk` block:** required `text`, optional `title` and `tone` (`"warn"` or `"bad"` only; no `items` field, which fails schema and causes the dashboard to drop the block):
  ```json
  {"kind": "risk", "tone": "warn", "title": "What would change this", "text": "If the rental shop cannot deliver before start time, Rent press loses its margin."}
  ```
- **Fixed constraints vs unknowns:** treat fixed facts (deadlines, required volume, fixed limits) as fixed—never add a toggle to relax a fixed constraint. Add controls only for genuine unknowns stated in the facts or supported boundary checks. When an unknown blocks an option, never invent a fallback path, recovery time, or `$0` cost; say what is blocked or unstated. Keep `reason`, applet outcomes, and `risk` consistent on bounds (`<=`), qualifiers (`"about"`/`"estimated"`), and open uncertainties.
- **Distinct pictures & phone readability (`390px`):** show each option's consequence under the current state without repeating the card table's static rows. Prefer CSS layout (stacked labeled tracks/bars, flex/grid, class-driven proportions in `css`) over numeric SVG geometry so labels stay readable (`>=12px`, never ~8px SVG text), marker/cutoff lines stay on tracks and never cross text, and JS `code` stays free of ungrounded geometry numbers (use keyed objects / `.find()` instead of numeric array indices).
- **Controls & top-level HTML (`lint.py`):** put top-level control element(s) or control-bearing group(s) (`<div role="group">` / `<label>` / `<button>`) **directly at the top level with no enclosing root wrapper**, immediately followed by **one** top-level `aria-live="polite"` result element (no prose/heading sibling between them). Keep static `<button type="button" data-option="<label>" aria-pressed="...">` in `html` (card order, 2–3 visible, rest in `<details><summary>N more option(s)</summary>...</details>`; button text = label alone, with optional `"Recommended"` on #1 only). One state redraws and keeps settings across clicks.
- **Shared UI (`kit.ui`):** synchronous global `window.kit` with frozen `cc-ui` bundle (plain JS, no JSX): `mount(target, view)` (selector/`Element`, reuses root, flushes synchronously, returns unmount), `h`, `Fragment`, `use{State,Effect,Memo}`, `Button` (`variant`: `"default"|"outline"|"secondary"|"destructive"|"ghost"|"link"`, `size`: `"default"|"sm"|"xs"|"lg"|"icon"`), `Badge` (`variant`: `"default"|"secondary"|"destructive"|"outline"`), `Card{,Header,Title,Description,Action,Content,Footer}`, `Collapsible{,Trigger,Content}`, `{button,badge}Variants`, and `compare` (`cc-ui/compare`: `mount(host, spec, opts)`, `validate`, `createState`, `narrow`, `resolveComparison`, `reduceState`, `getActiveDifferences`, `STYLES`).
  - **Avoid `CardAction` squeeze on phone:** `CardHeader` switches to a two-column grid (`1fr auto`) whenever `CardAction` is present, squeezing titles/outcomes to 1–2 words per line at `390px`. Put badges in a wrapping flex row inside `CardHeader` (no `CardAction`), and render outcome text + picture full-width inside `CardContent`.
  - **Picture applet (`kit.ui` + CSS layout, zero code numbers):**
    ```html
    <div class="opts" role="group" aria-label="Option">
      <button type="button" data-option="Rent press" aria-pressed="true">Rent press<small>Recommended</small></button>
      <button type="button" data-option="Split shift" aria-pressed="false">Split shift</button>
    </div>
    <div class="opts" role="group" aria-label="Helper availability">
      <button type="button" data-helper="yes" aria-pressed="true">Helper confirmed</button>
      <button type="button" data-helper="no" aria-pressed="false">No helper</button>
    </div>
    <div id="result" aria-live="polite"></div>
    ```
    ```css
    .opts { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 8px; }
    .opts button { min-height: 40px; padding: 6px 12px; border: 1px solid var(--line); border-radius: 8px; background: var(--bg); font: 600 13px/1.25 inherit; }
    .opts button[aria-pressed="true"] { border-color: var(--accent); background: var(--accent-soft); }
    .opts small { display: block; font-size: 11px; color: var(--accent); }
    .chips { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 4px; }
    .picture { display: grid; gap: 6px; margin-top: 10px; }
    .axis { display: flex; justify-content: space-between; font-size: 12px; color: var(--muted); }
    .track { position: relative; height: 14px; border-radius: 999px; background: var(--panel); }
    .bar { height: 100%; border-radius: 999px; }
    .bar.good { background: var(--good); }
    .bar.bad { background: var(--bad); }
    .bar.fast { width: 70%; }
    .bar.tight { width: 88%; }
    .bar.blocked { width: 100%; }
    .cutoff { position: absolute; top: -3px; bottom: -3px; left: 90%; width: 2px; background: var(--ink); }
    .outcome { margin: 0; font-size: 14px; line-height: 1.4; }
    ```
    ```js
    const { h, mount, Card, CardHeader, CardTitle, CardContent, Badge } = kit.ui;
    const CASES = {
      "Rent press": {
        yes: { cls: "fast good", badge: "Before cutoff", variant: "secondary", note: "Finishes at 11:30 for $80; rental lead time is unconfirmed." },
        no: { cls: "fast good", badge: "Before cutoff", variant: "secondary", note: "Finishes at 11:30 for $80 without a helper; rental lead time is unconfirmed." },
      },
      "Split shift": {
        yes: { cls: "tight good", badge: "Needs helper", variant: "outline", note: "Finishes at 11:50 for $25 if the helper arrives." },
        no: { cls: "blocked bad", badge: "Blocked", variant: "destructive", note: "Cannot finish before 12:00 without the helper; fallback time is unstated." },
      },
    };
    const state = { option: document.querySelector("[data-option]").dataset.option, helper: "yes" };
    const sync = (attr, val) => {
      for (const b of document.querySelectorAll(`[${attr}]`)) b.setAttribute("aria-pressed", String(b.getAttribute(attr) === val));
    };
    const draw = () => {
      const row = CASES[state.option][state.helper];
      mount("#result", h(Card, null,
        h(CardHeader, null,
          h(CardTitle, null, state.option),
          h("div", { className: "chips" },
            state.option === "Rent press" ? h(Badge, { variant: "default" }, "Recommended") : null,
            h(Badge, { variant: row.variant }, row.badge)
          )
        ),
        h(CardContent, null,
          h("p", { className: "outcome" }, row.note),
          h("div", { className: "picture", role: "img", "aria-label": `${state.option}: ${row.badge}` },
            h("div", { className: "axis" }, h("span", null, "Start"), h("span", null, "Cutoff 12:00")),
            h("div", { className: "track" },
              h("div", { className: `bar ${row.cls}` }),
              h("div", { className: "cutoff", "aria-hidden": "true" })
            )
          )
        )
      ));
    };
    document.addEventListener("click", (e) => {
      const opt = e.target.closest("[data-option]");
      const helper = e.target.closest("[data-helper]");
      if (opt) { state.option = opt.dataset.option; sync("data-option", state.option); }
      else if (helper) { state.helper = helper.dataset.helper; sync("data-helper", state.helper); }
      else return;
      draw();
    });
    draw();
    document.documentElement.dataset.openedMs = String(Math.round(performance.now()));
    ```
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
1. **Pack** (`pack.py` inlines `applet/applet.{html,css,js}` into `page.json`'s first `custom` block):
   `python3 pack.py <dir>`
2. **Draft validator** (checks card/page parity, top-level HTML order, `data-option` buttons, unsourced visible/code numbers, internal names, verdict-in-prose, and duplicate 5+-word sentences):
   `python3 lint.py <dir>/card.json <dir>/page.json`
3. **Offline card & page schema checks** (no daemon or send):
   - Card: `ccu check decide - < <dir>/card.json`
   - Page on **current `main` / installed CLI** (`ccu check` has no `--page` flag): `ccu check page - < <dir>/page.json`
   - Page on **decision-page enforcement candidate (`#765`)**: `ccu check page --page page-dec-0 - < <dir>/page.json` (and `--no-applet "<reason>"` on `lint.py`, `ccu check page`, and `ccu page` when no interactive trial fits; run `ccu check --help` if unsure which CLI build is active).
4. **Phone (`390px`) & desktop rendered inspection:** render the packed draft offline (scratch HTML/mocked dashboard only, no live data or sends) and inspect every option and toggle at `390px` and desktop against the supplied facts & number list ("any figure not from these?"): readable text/pictures (`>=12px`, no overlapping lines, no `CardAction` squeeze), usable `kit.ui` controls, unclipped verdicts, first use updates picture/state, and changed-fact check keeps fixed constraints, bounds, assumptions, and exceptions.
5. **Review before posting:** author -> existing independent reviewer (no new reviewer/tools) runs the same phone + desktop inspection. If failed, give prior card/page + findings to same role/model author for **at most one correction**, then same role/model reviewer checks again; if still failing, **do not post**.
6. **Post if passed:** `ccu decide <ask> "$(cat card.json)"` then `ccu page <lane> "$(cat page.json)" --page page-<decision>`.

[examples/receipt/](examples/receipt/): legacy layout only (use `kit.ui` + CSS layout above).
