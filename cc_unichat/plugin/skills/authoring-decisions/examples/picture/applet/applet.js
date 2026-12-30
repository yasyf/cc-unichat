const { h, mount, Card, CardHeader, CardTitle, CardContent, Badge } = kit.ui;
const CASES = {
  "Rent press": {
    yes: {
      badge: "Conditional on lead time",
      variant: "secondary",
      note: "Clears the 12:00 cutoff with the wider margin if rental delivery arrives in time; helper is not needed.",
      markers: [
        { dot: "warn", title: "Rental delivery", detail: "Lead time unconfirmed" },
        { dot: "good", title: "Press finishes", detail: "Wider margin if delivered" },
        { dot: "cutoff", cls: "is-cutoff", title: "12:00 cutoff", detail: "Fixed deadline" },
      ],
    },
    no: {
      badge: "Conditional on lead time",
      variant: "secondary",
      note: "Unaffected by a missing helper; clears the 12:00 cutoff with the wider margin only if rental delivery arrives in time.",
      markers: [
        { dot: "warn", title: "Rental delivery", detail: "Lead time unconfirmed" },
        { dot: "good", title: "Press finishes", detail: "No helper needed" },
        { dot: "cutoff", cls: "is-cutoff", title: "12:00 cutoff", detail: "Fixed deadline" },
      ],
    },
  },
  "Split shift": {
    yes: {
      badge: "Needs helper",
      variant: "outline",
      note: "Clears the 12:00 cutoff with the tighter margin once the helper arrives, avoiding the rental fee.",
      markers: [
        { dot: "good", title: "Helper arrives", detail: "Confirmed in this view" },
        { dot: "good", title: "Split finishes", detail: "Tighter margin before cutoff" },
        { dot: "cutoff", cls: "is-cutoff", title: "12:00 cutoff", detail: "Fixed deadline" },
      ],
    },
    no: {
      badge: "Blocked",
      variant: "destructive",
      note: "Cannot run the split without the helper; no finish before 12:00 and no fallback timing is stated.",
      markers: [
        { dot: "bad", title: "Helper missing", detail: "Split cannot run" },
        { dot: "empty", cls: "is-empty", title: "No finish", detail: "Fallback unstated" },
        { dot: "cutoff", cls: "is-cutoff", title: "12:00 cutoff", detail: "Fixed deadline" },
      ],
    },
  },
};

const state = { option: document.querySelector("[data-option]").dataset.option, helper: "yes" };

const sync = (attr, val) => {
  for (const b of document.querySelectorAll(`[${attr}]`)) {
    b.setAttribute("aria-pressed", String(b.getAttribute(attr) === val));
  }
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
      h("div", { className: "sequence", role: "group", "aria-label": `${state.option}: ${row.badge}` },
        h("p", { className: "seq-note" }, "Ordered milestones (unscaled)"),
        h("ol", { className: "markers" },
          ...row.markers.map((m) =>
            h("li", { key: m.title, className: m.cls ? `marker ${m.cls}` : "marker" },
              h("span", { className: `dot ${m.dot}`, "aria-hidden": "true" }),
              h("span", { className: "marker-body" },
                h("span", { className: "marker-title" }, m.title),
                h("span", { className: "marker-detail" }, m.detail)
              )
            )
          )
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
