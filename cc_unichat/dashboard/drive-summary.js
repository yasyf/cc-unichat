(() => {
  "use strict";

  const usdFormat = new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });

  const dateTimeFormat = new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  });

  function nonEmptyText(v) {
    return typeof v === "string" ? v.trim() : "";
  }

  function isPositiveInt(v) {
    return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v > 0;
  }

  function isPositiveUnixSec(v) {
    return typeof v === "number" && Number.isFinite(v) && v > 0;
  }

  function formatUnixSec(sec) {
    if (!isPositiveUnixSec(sec)) return "";
    const d = new Date(sec * 1000);
    return Number.isNaN(d.getTime()) ? "" : dateTimeFormat.format(d);
  }

  function isDriveActive(drv) {
    return Boolean(drv) && (typeof drv.active === "boolean" ? drv.active : true);
  }

  function normalizeSpend(raw) {
    if (raw === null || raw === undefined) return null;
    if (typeof raw === "object" && !Array.isArray(raw)) {
      const usd = raw.usd;
      if (typeof usd !== "number" || !Number.isFinite(usd) || usd < 0) return null;
      const windowLabel = nonEmptyText(raw.window) || "today Pacific";
      return { usd, window: windowLabel };
    }
    if (typeof raw === "number" && Number.isFinite(raw) && raw > 0) {
      return { usd: raw, window: "today Pacific" };
    }
    return null;
  }

  function progressCount(v) {
    if (Array.isArray(v)) return v.map(nonEmptyText).filter(Boolean).length;
    if (typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v >= 0) return v;
    return null;
  }

  function normalizeProgress(raw) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    const proven = progressCount(raw.proven);
    const remaining = progressCount(raw.remaining);
    if (proven === null || remaining === null) return null;
    return { proven, remaining };
  }

  function progressStat(kind, label, count) {
    const chip = document.createElement("span");
    chip.className = "progress-stat";
    chip.dataset.kind = kind;
    const k = document.createElement("span");
    k.className = "progress-stat-label";
    k.textContent = label;
    const v = document.createElement("span");
    v.className = "progress-stat-count";
    v.textContent = String(count);
    chip.append(k, v);
    return chip;
  }

  function renderProgress(progress) {
    const grp = document.createElement("div");
    grp.className = "context-group progress-group";
    const lbl = document.createElement("p");
    lbl.className = "context-label";
    lbl.textContent = "Progress";
    grp.appendChild(lbl);
    if (!progress) {
      const unknown = document.createElement("p");
      unknown.className = "progress-unknown";
      unknown.textContent = "Unknown: not reported yet";
      grp.appendChild(unknown);
      return grp;
    }
    const row = document.createElement("div");
    row.className = "progress-counts";
    row.append(
      progressStat("proven", "Proven", progress.proven),
      progressStat("remaining", "Remaining", progress.remaining)
    );
    grp.appendChild(row);
    return grp;
  }

  function normalizeApprovals(raw) {
    if (!Array.isArray(raw)) return [];
    const items = [];
    for (const entry of raw) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const id = nonEmptyText(entry.id);
      const head = nonEmptyText(entry.head);
      const checks = nonEmptyText(entry.checks);
      const approval = nonEmptyText(entry.approval);
      if (!id && !head) continue;
      items.push({ id: id || head, title: nonEmptyText(entry.title), head, checks, approval, lane: nonEmptyText(entry.lane) });
    }
    return items;
  }

  function normalizeBlockers(raw) {
    if (!Array.isArray(raw)) return [];
    const items = [];
    for (const entry of raw) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const id = nonEmptyText(entry.id);
      const title = nonEmptyText(entry.title);
      if (!id && !title) continue;
      items.push({ id, title: title || id });
    }
    return items;
  }

  function isRunningWork(item) {
    if (!item || typeof item !== "object" || Array.isArray(item)) return false;
    if (item.live === true || item.running === true) return true;
    const status = nonEmptyText(item.status).toLowerCase();
    return status === "running" || status === "working" || status === "in_progress";
  }

  function runningKeys(item) {
    return [item.id, item.about, item.run, item.task].map(nonEmptyText).filter(Boolean);
  }

  function runningTitle(item) {
    return ["title", "summary", "task_title", "advances", "id", "task"].map((k) => nonEmptyText(item[k])).find(Boolean) || "";
  }

  function formatWho(primary, fallback) {
    const sources = [primary, fallback].filter((s) => s && typeof s === "object" && !Array.isArray(s));
    const pick = (keys) => {
      for (const src of sources) {
        for (const k of keys) {
          const text = nonEmptyText(src[k]);
          if (text) return text;
        }
      }
      return "";
    };
    const seen = new Set();
    return [pick(["who", "label", "worker", "role", "owner"]), pick(["model"]), pick(["lane"])]
      .filter((t) => t && !seen.has(t.toLowerCase()) && seen.add(t.toLowerCase()))
      .join(" · ");
  }

  function normalizeRunning(driveData) {
    const rawRunning = Array.isArray(driveData && driveData.running) ? driveData.running : [];
    const work = driveData && driveData.work;
    const fromWorkRunning = Boolean(work && !Array.isArray(work) && typeof work === "object" && Array.isArray(work.running));
    const rawWork = Array.isArray(work) ? work : fromWorkRunning ? work.running : [];
    const workByKey = new Map();
    const activeWork = [];
    for (const w of rawWork) {
      if (!w || typeof w !== "object" || Array.isArray(w)) continue;
      for (const k of runningKeys(w)) if (!workByKey.has(k)) workByKey.set(k, w);
      if (fromWorkRunning || isRunningWork(w)) activeWork.push(w);
    }
    const items = [];
    const matchedWork = new Set();
    const seenKeys = new Set();
    for (const entry of rawRunning) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const title = runningTitle(entry);
      if (!title) continue;
      const keys = runningKeys(entry);
      const workMatch =
        keys.map((k) => workByKey.get(k)).find(Boolean) ||
        activeWork.find((w) => !matchedWork.has(w) && runningTitle(w).toLowerCase() === title.toLowerCase()) ||
        null;
      if (workMatch) {
        matchedWork.add(workMatch);
        for (const k of runningKeys(workMatch)) seenKeys.add(k);
      }
      for (const k of keys) seenKeys.add(k);
      const started = isPositiveUnixSec(entry.started)
        ? entry.started
        : isPositiveUnixSec(workMatch && workMatch.started)
          ? workMatch.started
          : null;
      items.push({ id: keys[0] || "", title, who: formatWho(entry, workMatch), started });
    }
    for (const w of activeWork) {
      if (matchedWork.has(w)) continue;
      const keys = runningKeys(w);
      if (keys.some((k) => seenKeys.has(k))) continue;
      const title = runningTitle(w);
      if (!title) continue;
      for (const k of keys) seenKeys.add(k);
      const started = isPositiveUnixSec(w.started) ? w.started : null;
      items.push({ id: keys[0] || "", title, who: formatWho(w, null), started });
    }
    return items;
  }

  function normalizePastDecisions(raw) {
    if (!Array.isArray(raw)) return [];
    const items = [];
    for (const entry of raw) {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
      const id = nonEmptyText(entry.id);
      const title = nonEmptyText(entry.title);
      if (!title && !id) continue;
      const seq = entry.answer_seq;
      const answerSeq = typeof seq === "number" && Number.isInteger(seq) && seq >= 0 ? seq : null;
      const undoUntil = isPositiveUnixSec(entry.undo_until) ? entry.undo_until : null;
      items.push({ id, title: title || id, answer: nonEmptyText(entry.answer), answerSeq, undoUntil });
    }
    return items;
  }

  function getBlockingCount(decision) {
    if (!decision || typeof decision !== "object") return 0;
    const rawCount = isPositiveInt(decision.blocking) ? decision.blocking : 0;
    const listCount = normalizeBlockers(decision.blockers).length;
    return Math.max(rawCount, listCount);
  }

  function shortHead(head) {
    return /^[0-9a-fA-F]{12,40}$/.test(head) ? head.slice(0, 7) : head;
  }

  function toneForStatus(value) {
    const lower = value.toLowerCase();
    if (
      lower === "green" ||
      lower === "pass" ||
      lower === "passing" ||
      lower === "passed" ||
      lower === "success" ||
      lower === "approved" ||
      lower === "ready"
    ) {
      return "ok";
    }
    if (
      lower === "red" ||
      lower === "fail" ||
      lower === "failing" ||
      lower === "failed" ||
      lower === "error" ||
      lower === "rejected" ||
      lower === "blocked" ||
      lower === "changes requested" ||
      lower === "changes_requested"
    ) {
      return "fail";
    }
    if (
      lower === "pending" ||
      lower === "running" ||
      lower === "queued" ||
      lower === "waiting" ||
      lower === "needed" ||
      lower === "requested" ||
      lower === "yellow" ||
      lower === "amber"
    ) {
      return "warn";
    }
    return "secondary";
  }

  function statusBadgeClass(value) {
    const tone = toneForStatus(value);
    return tone === "secondary" ? "badge badge-secondary" : `badge badge-${tone}`;
  }

  function formatHeaderState(stateEl, driveData, summary) {
    if (!stateEl) return;
    const source = driveData || summary;
    const stateText = nonEmptyText(source && source.state);
    if (stateText) {
      stateEl.textContent = stateText;
      stateEl.dataset.active = isDriveActive(source) ? "true" : "false";
      stateEl.hidden = false;
    } else {
      stateEl.textContent = "";
      delete stateEl.dataset.active;
      stateEl.hidden = true;
    }
  }

  function formatSummaryStatus(driveData) {
    const active = isDriveActive(driveData);
    const stateText = nonEmptyText(driveData.state);
    if (!active) {
      if (stateText && stateText.toLowerCase() !== "finished") {
        return { active: false, text: `Finished · ${stateText}` };
      }
      return { active: false, text: "Finished" };
    }
    if (stateText && stateText.toLowerCase() !== "active") {
      return { active: true, text: `Active · ${stateText}` };
    }
    return { active: true, text: "Active" };
  }

  function renderDriveSummary({ cardEl, spendEl, bodyEl, driveData, loading, error }) {
    if (!cardEl || !spendEl || !bodyEl) return;
    bodyEl.replaceChildren();
    spendEl.replaceChildren();
    spendEl.hidden = true;

    if (!driveData || loading || error) {
      cardEl.hidden = true;
      return;
    }

    const rawCounts =
      driveData.counts &&
      typeof driveData.counts === "object" &&
      !Array.isArray(driveData.counts)
        ? Object.entries(driveData.counts).filter(
            ([k, v]) => typeof k === "string" && k.trim().length > 0 && isPositiveInt(v)
          )
        : [];

    const running = normalizeRunning(driveData);
    const pastDecisions = normalizePastDecisions(driveData.past_decisions);

    const spend = normalizeSpend(driveData.spend);
    const approvals = normalizeApprovals(driveData.approvals);
    const progress = normalizeProgress(driveData.progress);

    if (
      !progress &&
      rawCounts.length === 0 &&
      running.length === 0 &&
      pastDecisions.length === 0 &&
      !spend &&
      approvals.length === 0
    ) {
      cardEl.hidden = true;
      return;
    }

    cardEl.hidden = false;

    if (spend) {
      const amountEl = document.createElement("span");
      amountEl.className = "context-spend-amount";
      amountEl.textContent = usdFormat.format(spend.usd);
      const winEl = document.createElement("span");
      winEl.className = "context-spend-window";
      winEl.textContent = spend.window;
      spendEl.append(amountEl, winEl);
      spendEl.hidden = false;
    }

    if (typeof driveData.active === "boolean" || nonEmptyText(driveData.state)) {
      const statusInfo = formatSummaryStatus(driveData);
      const row = document.createElement("div");
      row.className = "summary-status-row";
      row.dataset.active = statusInfo.active ? "true" : "false";
      const dot = document.createElement("span");
      dot.className = "summary-status-dot";
      dot.setAttribute("aria-hidden", "true");
      const text = document.createElement("span");
      text.className = "summary-status-text";
      text.textContent = statusInfo.text;
      row.append(dot, text);
      bodyEl.appendChild(row);
    }

    bodyEl.appendChild(renderProgress(progress));

    if (running.length > 0) {
      const grp = document.createElement("div");
      grp.className = "context-group running-group";
      const lbl = document.createElement("p");
      lbl.className = "context-label";
      lbl.textContent = "Running now";
      const ul = document.createElement("ul");
      ul.className = "running-list";
      for (const item of running) {
        const li = document.createElement("li");
        li.className = "running-item";
        if (item.id) li.dataset.runId = item.id;
        const titleEl = document.createElement("span");
        titleEl.className = "running-title";
        titleEl.textContent = item.title;
        li.appendChild(titleEl);
        if (item.who) {
          const whoEl = document.createElement("span");
          whoEl.className = "running-who";
          whoEl.textContent = item.who;
          li.appendChild(whoEl);
        }
        if (item.started !== null) {
          const formatted = formatUnixSec(item.started);
          if (formatted) {
            const startedEl = document.createElement("time");
            startedEl.className = "running-started";
            startedEl.setAttribute("datetime", new Date(item.started * 1000).toISOString());
            startedEl.textContent = `Started ${formatted}`;
            li.appendChild(startedEl);
          }
        }
        ul.appendChild(li);
      }
      grp.append(lbl, ul);
      bodyEl.appendChild(grp);
    }

    if (rawCounts.length > 0) {
      const grp = document.createElement("div");
      grp.className = "context-group";
      const lbl = document.createElement("p");
      lbl.className = "context-label";
      lbl.textContent = "Activity by stage, not completion";
      const wrap = document.createElement("div");
      wrap.className = "counts-list";
      for (const [stage, count] of rawCounts) {
        const chip = document.createElement("span");
        chip.className = "count-chip";
        const k = document.createElement("span");
        k.className = "count-chip-key";
        k.textContent = stage.trim();
        const v = document.createElement("span");
        v.className = "count-chip-val";
        v.textContent = String(count);
        chip.append(k, v);
        wrap.appendChild(chip);
      }
      grp.append(lbl, wrap);
      bodyEl.appendChild(grp);
    }

    if (approvals.length > 0) {
      const grp = document.createElement("div");
      grp.className = "context-group approval-group";

      const hdr = document.createElement("div");
      hdr.className = "approval-header";
      const lbl = document.createElement("p");
      lbl.className = "context-label";
      lbl.textContent = `PRs (${approvals.length})`;
      const roTag = document.createElement("span");
      roTag.className = "approval-readonly-tag";
      roTag.textContent = "Read-only";
      hdr.append(lbl, roTag);

      const ul = document.createElement("ul");
      ul.className = "approval-list";

      for (const pr of approvals) {
        const li = document.createElement("li");
        li.className = "approval-item";
        li.dataset.prId = pr.id;

        const top = document.createElement("div");
        top.className = "approval-head-row";
        const idEl = document.createElement("span");
        idEl.className = "approval-id";
        idEl.textContent = pr.title || pr.id;
        top.appendChild(idEl);

        if (pr.head) {
          const headEl = document.createElement("code");
          headEl.className = "approval-head";
          headEl.dataset.head = pr.head;
          headEl.title = pr.head;
          headEl.textContent = shortHead(pr.head);
          top.appendChild(headEl);
        }
        li.appendChild(top);

        if (pr.checks || (pr.approval && pr.lane)) {
          const badges = document.createElement("div");
          badges.className = "approval-badges";
          if (pr.checks) {
            const c = document.createElement("span");
            c.className = statusBadgeClass(pr.checks);
            c.dataset.field = "checks";
            c.textContent = `Checks: ${pr.checks}`;
            badges.appendChild(c);
          }
          if (pr.approval && pr.lane) {
            const a = document.createElement("a");
            a.className = "badge badge-secondary approval-open";
            const route = [driveData.id, pr.lane].map(encodeURIComponent).join("/lanes/");
            a.href = `#/drives/${route}/approval?id=${encodeURIComponent(pr.approval)}`;
            a.textContent = "Open approval";
            badges.appendChild(a);
          }
          li.appendChild(badges);
        }

        ul.appendChild(li);
      }

      grp.append(hdr, ul);
      bodyEl.appendChild(grp);
    }

    if (pastDecisions.length > 0) {
      const grp = document.createElement("div");
      grp.className = "context-group past-decisions-group";
      const lbl = document.createElement("p");
      lbl.className = "context-label";
      lbl.textContent = `Past decisions (${pastDecisions.length})`;
      const ul = document.createElement("ul");
      ul.className = "past-decisions-list";
      const nowSec = Date.now() / 1000;
      for (const item of pastDecisions) {
        const li = document.createElement("li");
        li.className = "past-decision-item";
        if (item.id) li.dataset.decisionId = item.id;
        if (item.answerSeq !== null) li.dataset.answerSeq = String(item.answerSeq);
        if (item.undoUntil !== null) li.dataset.undoUntil = String(item.undoUntil);
        const head = document.createElement("div");
        head.className = "past-decision-head";
        const titleEl = document.createElement("span");
        titleEl.className = "past-decision-title";
        titleEl.textContent = item.title;
        head.appendChild(titleEl);
        if (item.answer) {
          const ansEl = document.createElement("span");
          ansEl.className = "badge badge-ok past-decision-answer";
          ansEl.textContent = item.answer;
          head.appendChild(ansEl);
        }
        li.appendChild(head);
        if (item.undoUntil !== null && item.undoUntil > nowSec) {
          const formatted = formatUnixSec(item.undoUntil);
          if (formatted) {
            const winEl = document.createElement("time");
            winEl.className = "past-decision-window";
            winEl.setAttribute("datetime", new Date(item.undoUntil * 1000).toISOString());
            winEl.textContent = `Reversible until ${formatted}`;
            li.appendChild(winEl);
          }
        }
        ul.appendChild(li);
      }
      grp.append(lbl, ul);
      bodyEl.appendChild(grp);
    }
  }

  function renderDecisionBlockers(decision) {
    const blockers = normalizeBlockers(decision && decision.blockers);
    if (blockers.length === 0) return null;

    const section = document.createElement("section");
    section.className = "decision-blockers";
    section.setAttribute("aria-label", "Waiting for this decision");

    const hdr = document.createElement("div");
    hdr.className = "blockers-header";
    const title = document.createElement("span");
    title.className = "blockers-title";
    title.textContent = "Waiting for this decision";
    const count = getBlockingCount(decision);
    const badge = document.createElement("span");
    badge.className = "badge badge-warn";
    badge.textContent = String(count);
    hdr.append(title, badge);

    const ul = document.createElement("ul");
    ul.className = "blockers-list";
    for (const item of blockers) {
      const li = document.createElement("li");
      li.className = "blocker-item";
      if (item.id) {
        li.dataset.blockerId = item.id;
      }
      const label = document.createElement("span");
      label.className = "blocker-title";
      label.textContent = item.title;
      li.appendChild(label);
      ul.appendChild(li);
    }

    section.append(hdr, ul);

    if (count > blockers.length) {
      const more = document.createElement("p");
      more.className = "blockers-more";
      more.textContent = `+${count - blockers.length} more`;
      section.appendChild(more);
    }

    return section;
  }

  window.DriveSummary = {
    normalizeSpend,
    normalizeApprovals,
    normalizeBlockers,
    normalizeRunning,
    normalizePastDecisions,
    getBlockingCount,
    formatHeaderState,
    renderDriveSummary,
    renderDecisionBlockers,
  };
})();
