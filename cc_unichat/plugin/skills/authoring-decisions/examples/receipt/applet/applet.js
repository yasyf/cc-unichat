// What a sender's phone shows under each option. Events with the same bubble key edit that bubble
// in place; only events marked ping make the phone buzz.
const RECEIPT = { checking: "Picture sent · checking…", sent: "Picture sent ✓", plain: "Picture sent", rejected: "Picture rejected · tap to resend" };
const BAR = { t: 0.2, key: "r", text: "Checking picture…", tone: "wait", bar: true };
const OPTIONS = {
  "Update in place": {
    pass: [{ t: 0.2, key: "r", text: RECEIPT.checking, tone: "wait", ping: true }, { t: 4, key: "r", text: RECEIPT.sent, tone: "good" }],
    fail: [{ t: 0.2, key: "r", text: RECEIPT.checking, tone: "wait", ping: true }, { t: 4, key: "r", text: RECEIPT.rejected, tone: "bad" }],
    say: {
      pass: "A receipt at 0.2 s says checking, then changes to sent at 4 s. One ping.",
      fail: "The same receipt turns red at 4 s. Still one ping, and the sender resends from it.",
    },
  },
  "Progress bar": {
    pass: [BAR, { t: 4, key: "r", text: RECEIPT.sent, tone: "good", ping: true }],
    fail: [BAR, { t: 4, key: "r", text: RECEIPT.rejected, tone: "bad", ping: true }],
    say: {
      pass: "A bar fills from 0.2 s, and the one receipt lands with the only buzz at 4 s.",
      fail: "The bar gives way to a rejection at 4 s, so nothing sent earlier is withdrawn.",
    },
  },
  "Two messages": {
    pass: [{ t: 0.2, key: "r", text: RECEIPT.plain, tone: "good", ping: true }],
    fail: [{ t: 0.2, key: "r", text: RECEIPT.plain, tone: "good", ping: true }, { t: 4, key: "x", text: RECEIPT.rejected, tone: "bad", ping: true }],
    say: {
      pass: "A receipt at 0.2 s and nothing after, as fast as today's quickest path.",
      fail: "The receipt at 0.2 s says sent, then a second ping at 4 s takes it back.",
    },
  },
  "Wait for the check": {
    gap: true,
    pass: [{ t: 4, key: "r", text: RECEIPT.sent, tone: "good", ping: true }],
    fail: [{ t: 4, key: "r", text: RECEIPT.rejected, tone: "bad", ping: true }],
    say: {
      pass: "Nothing for 4 s, then one final receipt. On a slow phone the upload looks stuck until then.",
      fail: "Nothing for 4 s, then a rejection. No receipt is ever taken back.",
    },
  },
};

const state = { option: document.querySelector("[data-option]").dataset.option, view: "pass", t: 1 };
const screen = document.getElementById("screen");

const strip = (opt, events) => {
  const x = (t) => 10 + (t / 5) * 280;
  const marks = events.map((e) => `<circle class="${e.ping ? "ping" : "edit"}" cx="${x(e.t)}" cy="16" r="5"/>`).join("");
  const gap = opt.gap ? `<rect class="gap" x="${x(0)}" y="8" width="${x(4) - x(0)}" height="16" rx="3"/>` : "";
  return `<svg class="strip" viewBox="0 0 300 44" role="img" aria-label="Timeline from sending to 5 seconds">` +
    `${gap}<line x1="10" y1="16" x2="290" y2="16"/>${marks}` +
    `<line class="now" x1="${x(state.t)}" y1="4" x2="${x(state.t)}" y2="28"/>` +
    `<text x="10" y="40">0 s</text><text x="${x(4)}" y="40" text-anchor="middle">check ends</text><text x="290" y="40" text-anchor="end">5 s</text></svg>`;
};

const bubble = (e) => {
  const fill = e.bar ? `<i style="width:${Math.round(Math.min(1, (state.t - e.t) / (4 - e.t)) * 100)}%"></i>` : "";
  return `<div class="bubble ${e.tone}${e.bar ? " bar" : ""}" data-key="${e.key}">${kit.esc(e.text)}${fill}</div>`;
};

const draw = () => {
  const opt = OPTIONS[state.option];
  const events = opt[state.view];
  const shown = new Map();
  let pings = 0;
  for (const e of events) {
    if (e.t > state.t) continue;
    shown.set(e.key, e);
    if (e.ping) pings += 1;
  }
  const waiting = opt.gap && !shown.size ? `<div class="bubble ghost" data-key="none">Sending…</div>` : "";
  kit.patch(screen,
    `<div class="head"><span>Sender's phone at ${state.t.toFixed(1)} s</span><span>${pings} ${pings === 1 ? "ping" : "pings"}</span></div>` +
    `<div class="msgs"><div class="bubble me" data-key="me">Your picture</div>${[...shown.values()].map(bubble).join("")}${waiting}</div>` +
    strip(opt, events) +
    `<div class="legend"><span><i></i>phone buzzes</span><span><i class="edit"></i>screen changes</span>${opt.gap ? '<span><i class="gap"></i>no receipt yet</span>' : ""}</div>`);
  document.getElementById("at").textContent = `At ${state.t.toFixed(1)} s`;
  document.getElementById("say").textContent = opt.say[state.view];
};

const press = (attr, value) => {
  for (const b of document.querySelectorAll(`[${attr}]`)) b.setAttribute("aria-pressed", String(b.getAttribute(attr) === value));
};

document.addEventListener("click", (e) => {
  const opt = e.target.closest("[data-option]");
  const view = e.target.closest("[data-view]");
  if (opt) { state.option = opt.dataset.option; press("data-option", state.option); }
  else if (view) { state.view = view.dataset.view; press("data-view", state.view); }
  else return;
  draw();
});
document.getElementById("t").addEventListener("input", (e) => { state.t = Number(e.target.value) / 10; draw(); });
draw();
document.documentElement.dataset.openedMs = String(Math.round(performance.now()));
