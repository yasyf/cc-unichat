// What a sender's phone shows under each option. Events with the same bubble key edit that bubble
// in place; only events marked ping make the phone buzz.
const RECEIPT = { checking: "Picture sent · checking…", sent: "Picture sent ✓", plain: "Picture sent", rejected: "Picture rejected · tap to resend" };
const BAR = { t: 0.2, key: "r", text: "Checking picture…", tone: "wait", bar: true };
const OPTIONS = {
  "Update in place": {
    at02: "A checking receipt lands",
    pass: [{ t: 0.2, key: "r", text: RECEIPT.checking, tone: "wait", ping: true }, { t: 4, key: "r", text: RECEIPT.sent, tone: "good" }],
    fail: [{ t: 0.2, key: "r", text: RECEIPT.checking, tone: "wait", ping: true }, { t: 4, key: "r", text: RECEIPT.rejected, tone: "bad" }],
    during: {
      pass: "Checking now (1 ping so far); this receipt turns green at 4 s with no extra buzz.",
      fail: "Checking now (1 ping so far); at 4 s this same receipt turns red so the sender can resend.",
    },
    after: {
      pass: "Check passed at 4 s: the checking receipt turned green in place. Still 1 ping.",
      fail: "Check failed at 4 s: the same receipt turned red so the sender resends from it. Still 1 ping.",
    },
  },
  "Progress bar": {
    at02: "A progress bar starts",
    track: true,
    pass: [BAR, { t: 4, key: "r", text: RECEIPT.sent, tone: "good", ping: true }],
    fail: [BAR, { t: 4, key: "r", text: RECEIPT.rejected, tone: "bad", ping: true }],
    during: {
      pass: "Bar filling with 0 pings so far; the phone stays quiet until the receipt lands at 4 s.",
      fail: "Bar filling with 0 pings so far; no receipt has gone out before the 4 s rejection.",
    },
    after: {
      pass: "Check passed at 4 s: the bar became one final receipt with the only ping.",
      fail: "Check failed at 4 s: the bar turned into a rejection, so nothing earlier was retracted.",
    },
  },
  "Two messages": {
    at02: "A plain receipt lands",
    pass: [{ t: 0.2, key: "r", text: RECEIPT.plain, tone: "good", ping: true }],
    fail: [{ t: 0.2, key: "r", text: RECEIPT.plain, tone: "good", ping: true }, { t: 4, key: "x", text: RECEIPT.rejected, tone: "bad", ping: true }],
    during: {
      pass: "Already shows sent (1 ping so far); nothing else arrives when the check passes at 4 s.",
      fail: "Already shows sent (1 ping so far); drag past 4 s to see the retraction buzz in.",
    },
    after: {
      pass: "Check passed at 4 s with no second message. 1 ping, as fast as today.",
      fail: "Check failed at 4 s: a second ping retracted the earlier receipt (2 pings).",
    },
  },
  "Wait for the check": {
    gap: true,
    pass: [{ t: 4, key: "r", text: RECEIPT.sent, tone: "good", ping: true }],
    fail: [{ t: 4, key: "r", text: RECEIPT.rejected, tone: "bad", ping: true }],
    during: {
      pass: "Nothing back yet (0 pings so far); on a slow phone the upload looks stuck until 4 s.",
      fail: "Nothing back yet (0 pings so far); the phone stays silent until the rejection at 4 s.",
    },
    after: {
      pass: "Check passed at 4 s: one final receipt landed after the 4 s wait (1 ping).",
      fail: "Check failed at 4 s: a rejection landed after the 4 s wait, with nothing retracted (1 ping).",
    },
  },
};

const state = { option: document.querySelector("[data-option]").dataset.option, view: "pass", t: 1 };
const screen = document.getElementById("screen");

const strip = (opt, events) => {
  const x = (t) => 10 + (t / 5) * 280;
  const viewTone = state.view === "pass" ? "good" : "bad";
  const endLabel = state.view === "fail" ? "4 s rejected" : events.some((e) => e.t === 4) ? "4 s sent" : "4 s ok";
  const marks = events.map((e) => {
    const tone = e.t === 4 ? ` ${e.tone}` : "";
    return `<circle class="${e.ping ? "ping" : "edit"}${tone}" cx="${x(e.t)}" cy="16" r="5"/>`;
  }).join("");
  const gap = opt.gap ? `<rect class="gap" x="${x(0)}" y="8" width="${x(4) - x(0)}" height="16" rx="3"/>` : "";
  const track = opt.track ? `<rect class="track" x="${x(0.2)}" y="13" width="${x(4) - x(0.2)}" height="6" rx="3"/>` : "";
  const after = `<rect class="after ${state.view}" x="${x(4)}" y="8" width="${x(5) - x(4)}" height="16" rx="3"/>`;
  return `<svg class="strip" viewBox="0 0 300 44" role="img" aria-label="Timeline from sending to 5 seconds">` +
    `${gap}${track}${after}<line x1="10" y1="16" x2="290" y2="16"/>${marks}` +
    `<line class="now" x1="${x(state.t)}" y1="4" x2="${x(state.t)}" y2="28"/>` +
    `<text x="10" y="40">0 s</text><text class="lbl ${viewTone}" x="${x(4)}" y="40" text-anchor="middle">${endLabel}</text><text x="290" y="40" text-anchor="end">5 s</text></svg>`;
};

const bubble = (e) => {
  const fill = e.bar ? `<i style="width:${Math.round(Math.min(1, (state.t - e.t) / (4 - e.t)) * 100)}%"></i>` : "";
  return `<div class="bubble ${e.tone}${e.bar ? " bar" : ""}" data-key="${e.key}">${kit.esc(e.text)}${fill}</div>`;
};

const verdict = (opt, pings) => {
  if (state.t >= 4) return opt.after[state.view];
  if (state.t < 0.2 && !opt.gap) {
    return `Just sent (${pings} pings so far). ${opt.at02} at 0.2 s; the check ${state.view === "pass" ? "passes" : "fails"} at 4 s.`;
  }
  return opt.during[state.view];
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
  const viewTone = state.view === "pass" ? "good" : "bad";
  const tag = state.t < 4
    ? (state.view === "pass" ? "passes at 4 s" : "fails at 4 s")
    : (state.view === "pass" ? "check passed" : "check failed");
  kit.patch(screen,
    `<div class="head"><span>Phone at ${state.t.toFixed(1)} s</span><span><b class="tag ${viewTone}">${tag}</b> · ${pings} ${pings === 1 ? "ping" : "pings"}</span></div>` +
    `<div class="msgs"><div class="bubble me" data-key="me">Your picture</div>${[...shown.values()].map(bubble).join("")}${waiting}</div>` +
    strip(opt, events) +
    `<div class="legend"><span><i></i>phone buzzes</span><span><i class="edit"></i>screen changes</span>` +
    `${opt.gap ? '<span><i class="gap"></i>no receipt yet</span>' : ""}` +
    `${state.view === "fail" ? '<span><i class="bad"></i>check fails</span>' : ""}</div>`);
  document.getElementById("at").textContent = `At ${state.t.toFixed(1)} s`;
  document.getElementById("say").textContent = verdict(opt, pings);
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
