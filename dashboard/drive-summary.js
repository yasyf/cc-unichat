(() => {
  "use strict";

  const usdFormat = new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });
  const PROGRESS_SHOWN = 3;

  function nonEmptyText(v) {
    return typeof v === "string" ? v.trim() : "";
  }

  function isPositiveInt(v) {
    return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v > 0;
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

  function normalizeProgress(raw) {
    if (!raw || !Array.isArray(raw.proven) || !Array.isArray(raw.remaining)) return null;
    const clean = (list) => list.map(nonEmptyText).filter(Boolean);
    return { proven: clean(raw.proven), remaining: clean(raw.remaining) };
  }

  function progressItems(texts) {
    const ul = document.createElement("ul");
    ul.className = "progress-items";
    for (const text of texts) {
      const li = document.createElement("li");
      const cut = text.indexOf(" — ");
      if (cut > 0) {
        const part = document.createElement("strong");
        part.textContent = text.slice(0, cut);
        li.append(part, text.slice(cut));
      } else {
        li.textContent = text;
      }
      ul.appendChild(li);
    }
    return ul;
  }

  function progressList(kind, label, texts, empty) {
    const grp = document.createElement("div");
    grp.className = "progress-list";
    grp.dataset.kind = kind;
    const lbl = document.createElement("p");
    lbl.className = "context-label";
    lbl.textContent = label;
    const none = document.createElement("p");
    none.className = "progress-empty";
    none.textContent = empty;
    grp.append(lbl, texts.length ? progressItems(texts.slice(0, PROGRESS_SHOWN)) : none);
    if (texts.length > PROGRESS_SHOWN) {
      const more = document.createElement("details");
      const sum = document.createElement("summary");
      sum.textContent = `${texts.length - PROGRESS_SHOWN} more`;
      more.append(sum, progressItems(texts.slice(PROGRESS_SHOWN)));
      grp.appendChild(more);
    }
    return grp;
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
    grp.append(
      progressList("proven", "Proven", progress.proven, "None proven yet"),
      progressList("remaining", "Remaining", progress.remaining, "Nothing left")
    );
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
      items.push({ id: id || head, head, checks, approval });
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

    const rawRunning = Array.isArray(driveData.running)
      ? driveData.running.filter(
          (r) =>
            r &&
            typeof r === "object" &&
            (nonEmptyText(r.title).length > 0 || nonEmptyText(r.id).length > 0)
        )
      : [];

    const spend = normalizeSpend(driveData.spend);
    const approvals = normalizeApprovals(driveData.approvals);
    const progress = normalizeProgress(driveData.progress);

    if (
      !progress &&
      rawCounts.length === 0 &&
      rawRunning.length === 0 &&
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

    if (rawRunning.length > 0) {
      const grp = document.createElement("div");
      grp.className = "context-group";
      const lbl = document.createElement("p");
      lbl.className = "context-label";
      lbl.textContent = "Running now";
      const ul = document.createElement("ul");
      ul.className = "running-list";
      for (const item of rawRunning) {
        const li = document.createElement("li");
        li.className = "running-item";
        li.textContent = nonEmptyText(item.title) || nonEmptyText(item.id);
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
        idEl.textContent = pr.id;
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

        if (pr.checks || pr.approval) {
          const badges = document.createElement("div");
          badges.className = "approval-badges";
          if (pr.checks) {
            const c = document.createElement("span");
            c.className = statusBadgeClass(pr.checks);
            c.dataset.field = "checks";
            c.textContent = `Checks: ${pr.checks}`;
            badges.appendChild(c);
          }
          if (pr.approval) {
            const a = document.createElement("span");
            a.className = statusBadgeClass(pr.approval);
            a.dataset.field = "approval";
            a.textContent = `Approval: ${pr.approval}`;
            badges.appendChild(a);
          }
          li.appendChild(badges);
        }

        ul.appendChild(li);
      }

      grp.append(hdr, ul);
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
      if (item.id && item.id !== item.title) {
        const idEl = document.createElement("code");
        idEl.className = "blocker-id";
        idEl.textContent = item.id;
        li.appendChild(idEl);
      }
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
    getBlockingCount,
    formatHeaderState,
    renderDriveSummary,
    renderDecisionBlockers,
  };
})();
