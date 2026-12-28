import { renderBlocks, resolveLinkTarget } from "./page-blocks.js";

(() => {
  "use strict";

  const el = {
    driveName: document.getElementById("drive-name"),
    driveState: document.getElementById("drive-state"),
    driveWaiting: document.getElementById("drive-waiting"),
    switcherField: document.querySelector(".switcher-field"),
    driveSwitcher: document.getElementById("drive-switcher"),
    driveSwitcherText: document.getElementById("drive-switcher-text"),
    driveSwitcherMenu: document.getElementById("drive-switcher-menu"),
    refreshBtn: document.getElementById("refresh-btn"),
    statusBanner: document.getElementById("status-banner"),
    decisionContent: document.getElementById("decision-content"),
    waitingCard: document.getElementById("waiting-card"),
    waitingCount: document.getElementById("waiting-count"),
    waitingList: document.getElementById("waiting-list"),
    contextCard: document.getElementById("context-card"),
    contextSpend: document.getElementById("context-spend"),
    contextBody: document.getElementById("context-body"),
  };

  const summaryMod = window.DriveSummary;

  const state = {
    drives: [],
    drivesLoading: true,
    drivesError: null,
    selectedDriveId: null,
    switcherOpen: false,
    showOlderDrives: false,
    driveData: null,
    driveLoading: false,
    driveError: null,
    rowOrder: [],
    selectedDecisionId: null,
    retainedAnswer: null,
    inFlightSubmit: null,
    pendingRetry: null,
    notice: null,
    drivesListSeq: 0,
    driveFetchSeq: 0,
    driveAbort: null,
    pageFetchSeq: 0,
    pageAbort: null,
    stream: null,
    streamDriveId: null,
    streamSawSnapshot: false,
    streamLastEventId: "",
    streamPendingDriveId: null,
  };

  // Content-addressed immutable page payloads keyed only by page_content_url;
  // never caches decisions, drives, tokens, or answers.
  const pageContentCache = new Map();
  const PAGE_CONTENT_URL_RE = /^\/api\/drives\/[^/?#]+\/pages\/[^/?#]+\/[0-9a-f]{64}$/;

  function isValidPageContentUrl(url) {
    return (
      typeof url === "string" &&
      PAGE_CONTENT_URL_RE.test(url) &&
      !url.split("/").includes("..")
    );
  }

  function cancelPendingPageFetch() {
    state.pageFetchSeq += 1;
    if (state.pageAbort) {
      state.pageAbort.abort();
      state.pageAbort = null;
    }
  }

  function mergeDecisionPage(decision, pageData) {
    if (!decision || !pageData) return decision;
    const hasCardMap =
      Boolean(decision.links) && typeof decision.links === "object" && !Array.isArray(decision.links);
    const hasPageMap =
      Boolean(pageData.links) && typeof pageData.links === "object" && !Array.isArray(pageData.links);
    const pageMapNonEmpty = hasPageMap && Object.keys(pageData.links).length > 0;
    const mergedLinks =
      hasCardMap || pageMapNonEmpty
        ? { ...(hasCardMap ? decision.links : {}), ...(hasPageMap ? pageData.links : {}) }
        : null;
    return {
      ...decision,
      page_blocks: Array.isArray(pageData.page_blocks) ? pageData.page_blocks : [],
      story: typeof pageData.story === "string" ? pageData.story : decision.story,
      glance:
        pageData.glance && typeof pageData.glance === "object" && !Array.isArray(pageData.glance)
          ? pageData.glance
          : decision.glance,
      links: mergedLinks,
    };
  }

  function resolveDecisionForRender(decision) {
    if (!decision) return null;
    const url = decision.page_content_url;
    if (!isValidPageContentUrl(url)) return decision;
    const cached = pageContentCache.get(url);
    return cached ? mergeDecisionPage(decision, cached) : decision;
  }

  async function ensureSelectedPageContent(decision) {
    cancelPendingPageFetch();
    if (!decision || !isValidPageContentUrl(decision.page_content_url)) return;
    const url = decision.page_content_url;
    if (pageContentCache.has(url)) return;

    const driveId = state.selectedDriveId;
    const decisionId = decision.id;
    const seq = state.pageFetchSeq;
    const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    state.pageAbort = controller;

    let res;
    try {
      res = await fetch(url, {
        cache: "force-cache",
        credentials: "same-origin",
        signal: controller ? controller.signal : undefined,
        headers: { Accept: "application/json" },
      });
    } catch (err) {
      if (err && err.name === "AbortError") return;
      return;
    }
    if (seq !== state.pageFetchSeq) return;
    if (!res.ok) return;

    let data = null;
    try {
      data = await res.json();
    } catch (_) {
      return;
    }
    if (seq !== state.pageFetchSeq) return;
    if (!data || typeof data !== "object" || Array.isArray(data)) return;

    const pageData = {
      page_blocks: Array.isArray(data.page_blocks) ? data.page_blocks : [],
      story: typeof data.story === "string" ? data.story : null,
      glance:
        data.glance && typeof data.glance === "object" && !Array.isArray(data.glance)
          ? data.glance
          : null,
      links:
        data.links && typeof data.links === "object" && !Array.isArray(data.links)
          ? data.links
          : null,
    };
    pageContentCache.set(url, pageData);

    const current = getRetainedAnswer()?.decision || getSelectedDecision();
    if (
      state.selectedDriveId !== driveId ||
      !current ||
      current.id !== decisionId ||
      current.page_content_url !== url
    ) {
      return;
    }
    const prevScrollY = window.scrollY;
    const hadTitleFocus =
      document.activeElement &&
      document.activeElement.classList &&
      document.activeElement.classList.contains("decision-title") &&
      el.decisionContent.contains(document.activeElement);
    renderDecisionCard();
    if (prevScrollY > 0) window.scrollTo(0, prevScrollY);
    if (hadTitleFocus) {
      const nextTitle = el.decisionContent.querySelector(".decision-title");
      if (nextTitle) nextTitle.focus({ preventScroll: true });
    }
  }
  function focusDecisionTitle() {
    window.scrollTo(0, 0);
    const title = el.decisionContent.querySelector(".decision-title");
    if (!title) return;
    title.focus({ preventScroll: true });
    const rect = title.getBoundingClientRect();
    const vh = window.innerHeight || document.documentElement.clientHeight || 0;
    if (rect.top < 0 || rect.bottom > vh) {
      title.scrollIntoView({ block: "start" });
    }
  }

  function scrollReceiptIntoView() {
    const receipt = el.decisionContent.querySelector(".decision-receipt");
    if (!receipt) return;
    const rect = receipt.getBoundingClientRect();
    const vh = window.innerHeight || document.documentElement.clientHeight || 0;
    if (vh > 0 && (rect.top < 0 || rect.bottom > vh)) {
      receipt.scrollIntoView({ block: "nearest" });
    }
  }

  function finishSubmit(payload) {
    if (state.inFlightSubmit !== payload) return;
    const pendingDriveId = state.streamPendingDriveId;
    state.streamPendingDriveId = null;
    state.inFlightSubmit = null;
    render();
    if (pendingDriveId && pendingDriveId === state.selectedDriveId) {
      invalidateSelectedDrive(pendingDriveId);
    }
  }

  const dateTimeFormat = new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  });

  function createRequestId() {
    if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
      return crypto.randomUUID();
    }
    return `req-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
  }

  function isPositiveInt(v) {
    return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v > 0;
  }

  function isKnownSince(v) {
    return typeof v === "number" && Number.isFinite(v) && v > 0;
  }

  function formatSince(sinceSec) {
    if (!isKnownSince(sinceSec)) return "";
    const d = new Date(sinceSec * 1000);
    if (Number.isNaN(d.getTime())) return "";
    return dateTimeFormat.format(d);
  }

  function formatSinceIso(sinceSec) {
    if (!isKnownSince(sinceSec)) return "";
    const d = new Date(sinceSec * 1000);
    return Number.isNaN(d.getTime()) ? "" : d.toISOString();
  }

  function nonEmptyText(v) {
    return typeof v === "string" ? v.trim() : "";
  }

  function isDriveActive(drv) {
    return Boolean(drv) && (typeof drv.active === "boolean" ? drv.active : true);
  }

  // Same-origin relative path only; the daemon sends null when a decision has no page.
  function isValidPageUrl(url) {
    return (
      typeof url === "string" &&
      /^\/[A-Za-z0-9][A-Za-z0-9._~\/-]*$/.test(url) &&
      !url.split("/").includes("..")
    );
  }

  function normText(v) {
    return nonEmptyText(v)
      .replace(/\{[^{}|\r\n\s]+\|([^{}|\r\n]+)\}/g, "$1")
      .replace(/\s+/g, " ")
      .toLowerCase();
  }

  function isRedundantText(candidate, seenTexts) {
    const norm = normText(candidate);
    if (!norm) return true;
    for (const seen of seenTexts) {
      if (seen === norm || (norm.length >= 24 && seen.includes(norm))) return true;
    }
    return false;
  }

  function storyBlockTexts(b) {
    if (!b || b.kind !== "story") return [];
    const out = [];
    const happened = normText(b.happened);
    const matters = normText(b.matters);
    if (happened) out.push(happened);
    if (matters) out.push(matters);
    if (happened && matters) out.push(`${happened} ${matters}`);
    if (Array.isArray(b.beats)) {
      for (const beat of b.beats) {
        const t = normText(typeof beat === "string" ? beat : beat && beat.text);
        if (t) out.push(t);
      }
    }
    return out;
  }

  function hasStoryContent(b) {
    return Boolean(b && b.kind === "story" && storyBlockTexts(b).length > 0);
  }

  function blockKey(b) {
    return JSON.stringify([
      b.kind,
      nonEmptyText(b.text),
      nonEmptyText(b.happened),
      nonEmptyText(b.matters),
      b.beats,
    ]);
  }

  // Lead with the distinct story (What happened / Why it matters), plus any distinct page summary once.
  function pickLeadBlocks(decision) {
    const storyBlock =
      (Array.isArray(decision.card_blocks) && decision.card_blocks.find(hasStoryContent)) ||
      (Array.isArray(decision.page_blocks) && decision.page_blocks.find(hasStoryContent)) ||
      (Array.isArray(decision.blocks) && decision.blocks.find(hasStoryContent)) ||
      null;
    const summaryText = nonEmptyText(decision.story);
    const normSummary = normText(summaryText);
    const leadBlocks = [];
    const seenTexts = new Set();

    if (storyBlock) {
      leadBlocks.push(storyBlock);
      for (const t of storyBlockTexts(storyBlock)) seenTexts.add(t);
      if (summaryText && !isRedundantText(summaryText, seenTexts)) {
        leadBlocks.push({ kind: "text", text: summaryText });
        seenTexts.add(normSummary);
      }
    } else if (summaryText) {
      leadBlocks.push({ kind: "text", text: summaryText });
      seenTexts.add(normSummary);
    } else {
      const card = Array.isArray(decision.card_blocks) ? decision.card_blocks : [];
      const firstText = card.find((b) => b && b.kind === "text" && nonEmptyText(b.text));
      if (firstText) {
        leadBlocks.push(firstText);
        seenTexts.add(normText(firstText.text));
      }
    }

    return {
      leadBlocks,
      leadKeys: new Set(leadBlocks.map(blockKey)),
      seenTexts,
      hasStory: Boolean(storyBlock),
    };
  }

  const BARE_STATUS_RE = /^(?:open|waiting|pending|done|closed|answered|active|running)$/i;

  function pickGlance(decision, seenTexts) {
    const rawGlance =
      decision && decision.glance && typeof decision.glance === "object" && !Array.isArray(decision.glance)
        ? decision.glance
        : null;
    let status = nonEmptyText(rawGlance && rawGlance.status);
    let next = nonEmptyText(rawGlance && rawGlance.next);
    let changed = nonEmptyText(rawGlance && rawGlance.changed);
    let why = nonEmptyText(rawGlance && rawGlance.why);
    let tone = nonEmptyText(rawGlance && rawGlance.tone);
    let hoistedStatusBlock = null;

    if (!rawGlance) {
      const topStatus = nonEmptyText(decision && decision.status);
      if (topStatus && !BARE_STATUS_RE.test(topStatus)) status = topStatus;
      next = nonEmptyText(decision && decision.next);
    }

    if (!status && !next && !changed) {
      for (const source of ["page_blocks", "card_blocks"]) {
        const raw = decision && decision[source];
        if (!Array.isArray(raw)) continue;
        const found = raw.find(
          (b) =>
            b &&
            b.kind === "status" &&
            !Array.isArray(b.items) &&
            (nonEmptyText(b.status) || nonEmptyText(b.next) || nonEmptyText(b.text))
        );
        if (found) {
          hoistedStatusBlock = found;
          status = nonEmptyText(found.status) || nonEmptyText(found.text);
          next = nonEmptyText(found.next);
          changed = nonEmptyText(found.changed);
          why = nonEmptyText(found.why);
          tone = nonEmptyText(found.tone) || nonEmptyText(found.state);
          break;
        }
      }
    }

    if (status && isRedundantText(status, seenTexts)) status = "";
    const statusNorm = normText(status);
    if (
      next &&
      (isRedundantText(next, seenTexts) ||
        (statusNorm && isRedundantText(next, new Set([statusNorm]))))
    ) {
      next = "";
    }
    if (!status && !next && !changed) return null;
    return { tone: tone || "info", status, changed, next, why, hoistedStatusBlock };
  }

  function isDuplicateLeadBlock(b, leadInfo, glance) {
    if (leadInfo.leadKeys.has(blockKey(b))) return true;
    if (b.kind === "story" && leadInfo.hasStory) {
      const texts = storyBlockTexts(b);
      if (texts.length > 0 && texts.every((t) => leadInfo.seenTexts.has(t))) return true;
    }
    if (b.kind === "text" && isRedundantText(b.text, leadInfo.seenTexts)) return true;
    if (glance && glance.hoistedStatusBlock && b === glance.hoistedStatusBlock) return true;
    if (
      b.kind === "status" &&
      glance &&
      !Array.isArray(b.items) &&
      (!nonEmptyText(b.status) || normText(b.status) === normText(glance.status)) &&
      (!nonEmptyText(b.next) || normText(b.next) === normText(glance.next)) &&
      (!nonEmptyText(b.text) ||
        normText(b.text) === normText(glance.status) ||
        normText(b.text) === normText(glance.next))
    ) {
      return true;
    }
    return false;
  }

  function defaultFoldTitle(b) {
    if (nonEmptyText(b.title)) return b.title;
    const k = b.kind === "visual" ? String(b.visual || "") : b.kind;
    if (k === "compare") return "Compare options";
    if (k === "table") return "Supporting table";
    if (k === "links") return "Supporting links";
    if (k === "code" || k.startsWith("code:")) return "Supporting code";
    return b.kind.replace(/_/g, " ");
  }

  function tableFirstCol(b) {
    if (!b || b.kind !== "table" || !Array.isArray(b.rows)) return [];
    const out = [];
    for (const row of b.rows) {
      const cells = Array.isArray(row) ? row : row && Array.isArray(row.cells) ? row.cells : null;
      if (!cells || cells.length === 0) continue;
      const first = cells[0];
      const text =
        first && typeof first === "object" && !Array.isArray(first) ? first.text : first;
      const norm = normText(typeof text === "string" ? text : String(text ?? ""));
      if (norm) out.push(norm);
    }
    return out;
  }

  function sameList(a, b) {
    return a.length > 0 && a.length === b.length && a.every((v, i) => v === b[i]);
  }

  function pageCoversCardTable(pageBlocks, cardTable) {
    const cardRows = tableFirstCol(cardTable);
    const cardCols = Array.isArray(cardTable.columns)
      ? cardTable.columns.map((c) => normText(String(c ?? "")))
      : [];
    return pageBlocks.some((b) => {
      if (!b || typeof b !== "object") return false;
      if (b.kind === "compare" || (b.kind === "visual" && b.visual === "compare")) return true;
      if (b.kind !== "table") return false;
      const pageRows = tableFirstCol(b);
      if (cardRows.length >= 2 && sameList(cardRows, pageRows)) return true;
      const pageCols = Array.isArray(b.columns)
        ? b.columns.map((c) => normText(String(c ?? "")))
        : [];
      return sameList(cardCols, pageCols) && sameList(cardRows, pageRows);
    });
  }

  // Keep the card's original comparison table and its qualifying intro once when the page does not replace them.
  function pickCardComparison(decision, leadInfo, glance) {
    const card = Array.isArray(decision.card_blocks) ? decision.card_blocks : [];
    const tableIdx = card.findIndex(
      (b) => b && typeof b === "object" && b.kind === "table" && Array.isArray(b.rows) && b.rows.length > 0
    );
    if (tableIdx === -1) {
      return { hasTable: false, title: "", blocks: [], usedBlocks: new Set(), usedTexts: new Set() };
    }
    const cardTable = card[tableIdx];
    const pageBlocks = Array.isArray(decision.page_blocks) ? decision.page_blocks : [];
    if (pageBlocks.length > 0 && pageCoversCardTable(pageBlocks, cardTable)) {
      return { hasTable: true, title: "", blocks: [], usedBlocks: new Set(), usedTexts: new Set() };
    }

    const usedBlocks = new Set([cardTable]);
    const usedTexts = new Set();
    const before = [];
    const after = [];
    const tableIntroNorm = normText(cardTable.text);
    const seen = new Set(leadInfo.seenTexts);

    for (let i = 0; i < card.length; i += 1) {
      if (i === tableIdx) continue;
      const b = card[i];
      if (!b || typeof b !== "object" || b.kind !== "text") continue;
      if (isDuplicateLeadBlock(b, leadInfo, glance)) continue;
      const norm = normText(b.text);
      if (!norm || isRedundantText(b.text, seen)) continue;
      if (tableIntroNorm && isRedundantText(b.text, new Set([tableIntroNorm]))) {
        usedBlocks.add(b);
        continue;
      }
      usedBlocks.add(b);
      usedTexts.add(norm);
      seen.add(norm);
      if (i < tableIdx) before.push(b);
      else after.push(b);
    }

    const showTableText = Boolean(tableIntroNorm) && !isRedundantText(cardTable.text, seen);
    if (showTableText) usedTexts.add(tableIntroNorm);
    const tableBlock = {
      ...cardTable,
      title: "",
      text: showTableText ? cardTable.text : "",
      fold: false,
    };

    return {
      hasTable: true,
      title: nonEmptyText(cardTable.title) || "Compare options",
      blocks: [...before, tableBlock, ...after],
      usedBlocks,
      usedTexts,
    };
  }

  // The native daemon sends ordered card_blocks and page_blocks. The page is the
  // interactive form, so it wins; the rest of the card is its summary and would only repeat it.
  // Interactive custom applets move ahead of the choices as a trial; repetitive supporting blocks
  // on a page with an interactive trial tuck into obvious folds.
  function pickDecisionBlocks(decision, leadInfo, glance, cardComparison) {
    for (const source of ["page_blocks", "card_blocks", "blocks"]) {
      const raw = decision[source];
      if (!Array.isArray(raw) || raw.length === 0) continue;
      const filtered = raw.filter(
        (b) =>
          b &&
          typeof b === "object" &&
          typeof b.kind === "string" &&
          b.kind !== "options" &&
          !isDuplicateLeadBlock(b, leadInfo, glance) &&
          !(cardComparison && cardComparison.usedBlocks.has(b)) &&
          !(cardComparison && b.kind === "text" && isRedundantText(b.text, cardComparison.usedTexts))
      );
      const trialBlocks = filtered.filter(
        (b) => b.kind === "custom" && !nonEmptyText(b.group) && b.fold !== true
      );
      const rest = filtered.filter((b) => !trialBlocks.includes(b));
      const tuckSupporting = source === "page_blocks" && trialBlocks.length > 0;
      const blocks = rest.map((b) => {
        const k = b.kind === "visual" ? String(b.visual || "") : b.kind;
        if (
          tuckSupporting &&
          b.fold !== false &&
          b.fold !== true &&
          !nonEmptyText(b.group) &&
          (k === "compare" || k === "table" || k === "links" || k === "code" || k.startsWith("code:"))
        ) {
          return { ...b, fold: true, title: defaultFoldTitle(b) };
        }
        return b;
      });
      return { source, trialBlocks, blocks };
    }
    return { source: "", trialBlocks: [], blocks: [] };
  }

  function findOptionsBlock(decision) {
    for (const source of ["card_blocks", "page_blocks"]) {
      const raw = decision[source];
      if (!Array.isArray(raw)) continue;
      const found = raw.find((b) => b && typeof b === "object" && b.kind === "options");
      if (found) return found;
    }
    return null;
  }

  const PAGE_LINK_RE = /\{page-dec-([0-9]+)\|([^{}|\r\n]+)\}/g;
  const REF_LINK_RE = /\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}/g;

  function decisionLinkMap(decision) {
    const links = decision && decision.links;
    return Boolean(links) && typeof links === "object" && !Array.isArray(links) ? links : null;
  }

  function appendRichText(container, text, links = null) {
    if (typeof text !== "string" || text.length === 0) return;
    const mapped = Boolean(links) && typeof links === "object" && !Array.isArray(links);
    const re = mapped ? REF_LINK_RE : PAGE_LINK_RE;
    let lastIndex = 0;
    re.lastIndex = 0;
    let match;
    while ((match = re.exec(text)) !== null) {
      const label = match[2].trim();
      if (!label) continue;
      if (match.index > lastIndex) {
        container.appendChild(document.createTextNode(text.slice(lastIndex, match.index)));
      }
      const href = mapped ? resolveLinkTarget(match[1], links) : `/api/pages/page-dec-${match[1]}`;
      if (href) {
        const link = document.createElement("a");
        link.className = "inline-page-link";
        link.href = href;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = label;
        container.appendChild(link);
      } else {
        container.appendChild(document.createTextNode(label));
      }
      lastIndex = match.index + match[0].length;
    }
    if (lastIndex < text.length) {
      container.appendChild(document.createTextNode(text.slice(lastIndex)));
    }
  }

  function partitionDrives(drives) {
    const waiting = [];
    const active = [];
    const older = [];
    for (const drv of drives) {
      if (isPositiveInt(drv.waiting)) {
        waiting.push(drv);
      } else if (isDriveActive(drv)) {
        active.push(drv);
      } else {
        older.push(drv);
      }
    }
    return { waiting, active, older };
  }

  function pickDefaultDriveId(drives) {
    if (!Array.isArray(drives) || drives.length === 0) return null;
    const { waiting, active, older } = partitionDrives(drives);
    if (waiting.length > 0) return waiting[0].id;
    if (active.length > 0) return active[0].id;
    return older.length > 0 ? older[0].id : drives[0].id;
  }

  function normalizeOption(raw) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    const id = typeof raw.id === "string" && raw.id.length > 0 ? raw.id : "";
    const label = typeof raw.label === "string" && raw.label.length > 0 ? raw.label : "";
    return id && label ? { id, label } : null;
  }

  function normalizeOptions(raw) {
    if (!Array.isArray(raw)) return [];
    const out = [];
    for (const item of raw) {
      const opt = normalizeOption(item);
      if (opt) out.push(opt);
    }
    return out;
  }

  function getConsequence(decision, option) {
    const map = decision && decision.consequences;
    if (!map || typeof map !== "object" || Array.isArray(map) || !option) return "";
    if (!Object.prototype.hasOwnProperty.call(map, option.label)) return "";
    return nonEmptyText(map[option.label]);
  }

  // When a card carries its own comparison table, read per-option notes from the options block
  // rather than the legacy semicolon-flattened table rows in decision.consequences.
  function getOptionNote(decision, option, optionsBlock, hideFlattenedTable) {
    if (hideFlattenedTable && optionsBlock && Array.isArray(optionsBlock.options) && option) {
      const entry = optionsBlock.options.find(
        (o) => o && typeof o === "object" && o.label === option.label
      );
      if (!entry) return "";
      const parts = [];
      const detail = nonEmptyText(entry.detail);
      if (detail) parts.push(detail);
      const cost = nonEmptyText(entry.cost);
      if (cost) parts.push(`Cost: ${cost}`);
      return parts.join("; ");
    }
    return getConsequence(decision, option);
  }

  function normalizeTables(tables) {
    if (!Array.isArray(tables)) return [];
    const valid = [];
    for (const tbl of tables) {
      if (!tbl || typeof tbl !== "object" || Array.isArray(tbl)) continue;
      const cols = Array.isArray(tbl.columns)
        ? tbl.columns.map((c) => (typeof c === "string" ? c : ""))
        : [];
      const hasCols = cols.some((c) => c.trim().length > 0);
      const rows = Array.isArray(tbl.rows)
        ? tbl.rows
            .filter((r) => Array.isArray(r))
            .map((r) => r.map((cell) => (typeof cell === "string" ? cell : "")))
            .filter((r) => r.some((cell) => cell.trim().length > 0))
        : [];
      if (rows.length === 0) continue;
      const colCount = Math.max(cols.length, ...rows.map((r) => r.length), 0);
      if (colCount === 0) continue;
      valid.push({ cols, hasCols, rows, colCount });
    }
    return valid;
  }

  function createChevronIcon() {
    const ns = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("class", "switcher-chevron");
    svg.setAttribute("aria-hidden", "true");
    svg.setAttribute("viewBox", "0 0 16 16");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "1.6");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    const path = document.createElementNS(ns, "path");
    path.setAttribute("d", "M4 6l4 4 4-4");
    svg.appendChild(path);
    return svg;
  }

  function pickOldestKnownDecisionId(decisions) {
    if (!Array.isArray(decisions) || decisions.length === 0) return null;
    let oldest = null;
    for (const dec of decisions) {
      if (isKnownSince(dec.since)) {
        if (oldest === null || dec.since < oldest.since) {
          oldest = dec;
        }
      }
    }
    return oldest ? oldest.id : decisions[0].id;
  }

  function stabilizeOrder(decisions, prevOrder) {
    if (!Array.isArray(decisions)) return { ordered: [], order: [] };
    if (!Array.isArray(prevOrder) || prevOrder.length === 0) {
      return { ordered: decisions.slice(), order: decisions.map((d) => d.id) };
    }
    const byId = new Map();
    for (const dec of decisions) {
      byId.set(dec.id, dec);
    }
    const ordered = [];
    const seen = new Set();
    for (const id of prevOrder) {
      if (byId.has(id)) {
        ordered.push(byId.get(id));
        seen.add(id);
      }
    }
    for (const dec of decisions) {
      if (!seen.has(dec.id)) {
        ordered.push(dec);
        seen.add(dec.id);
      }
    }
    return { ordered, order: ordered.map((d) => d.id) };
  }

  function normalizePastDecision(raw) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    const id = nonEmptyText(raw.id);
    const answer = nonEmptyText(raw.answer);
    if (!id || !answer) return null;
    const answer_seq = isPositiveInt(raw.answer_seq) ? raw.answer_seq : null;
    const undo_until =
      typeof raw.undo_until === "number" && Number.isFinite(raw.undo_until) && raw.undo_until > 0
        ? raw.undo_until
        : null;
    return { id, title: nonEmptyText(raw.title) || id, answer, answer_seq, undo_until };
  }

  function getRetainedAnswer() {
    return state.retainedAnswer && state.retainedAnswer.drive === state.selectedDriveId
      ? state.retainedAnswer
      : null;
  }

  function canUndoRetained(retained) {
    if (!retained || !isPositiveInt(retained.answer_seq)) return false;
    if (retained.undo_until === undefined) return true;
    return (
      typeof retained.undo_until === "number" &&
      Number.isFinite(retained.undo_until) &&
      Date.now() / 1000 < retained.undo_until
    );
  }

  function pickRecentUndoablePast(pastDecisions) {
    if (!Array.isArray(pastDecisions) || pastDecisions.length === 0) return null;
    const nowSec = Date.now() / 1000;
    let best = null;
    for (const entry of pastDecisions) {
      if (
        !entry ||
        !isPositiveInt(entry.answer_seq) ||
        typeof entry.undo_until !== "number" ||
        nowSec >= entry.undo_until
      ) {
        continue;
      }
      if (!best || entry.answer_seq >= best.answer_seq) {
        best = entry;
      }
    }
    return best;
  }

  function getSelectedDecision() {
    if (!state.driveData || !Array.isArray(state.driveData.decisions)) return null;
    return state.driveData.decisions.find((d) => d.id === state.selectedDecisionId) || null;
  }

  function sameOptions(a, b) {
    const left = normalizeOptions(a);
    const right = normalizeOptions(b);
    if (left.length !== right.length) return false;
    for (let i = 0; i < left.length; i += 1) {
      if (left[i].id !== right[i].id || left[i].label !== right[i].label) return false;
    }
    return true;
  }

  function sameDecision(a, b) {
    return Boolean(a && b) && JSON.stringify(a) === JSON.stringify(b);
  }

  function closeDriveStream() {
    if (state.stream) state.stream.close();
    state.stream = null;
    state.streamDriveId = null;
    state.streamSawSnapshot = false;
    state.streamLastEventId = "";
    state.streamPendingDriveId = null;
  }

  function invalidateSelectedDrive(driveId) {
    if (!driveId || driveId !== state.selectedDriveId) return;
    if (state.inFlightSubmit) {
      state.streamPendingDriveId = driveId;
      return;
    }
    fetchDrive(driveId, { preserveOrder: true, preserveScroll: true, preserveNotice: false, fromStream: true });
  }

  function connectDriveStream(driveId) {
    if (state.stream && state.streamDriveId === driveId && state.stream.readyState !== EventSource.CLOSED) {
      return;
    }
    closeDriveStream();
    if (!driveId || typeof EventSource !== "function") return;
    const source = new EventSource(`/stream?drive=${encodeURIComponent(driveId)}`);
    state.stream = source;
    state.streamDriveId = driveId;
    source.addEventListener("message", (ev) => {
      if (state.stream !== source || state.selectedDriveId !== driveId) return;
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch (_) {
        return;
      }
      if (!msg || typeof msg !== "object" || Array.isArray(msg)) return;
      const prevId = state.streamLastEventId;
      const nextId = typeof ev.lastEventId === "string" && ev.lastEventId ? ev.lastEventId : "";
      if (nextId) state.streamLastEventId = nextId;
      if ("history" in msg) {
        const wasOpen = state.streamSawSnapshot;
        state.streamSawSnapshot = true;
        if (wasOpen && (!prevId || !nextId || nextId !== prevId || (Array.isArray(msg.history) && msg.history.length > 0))) {
          invalidateSelectedDrive(driveId);
        }
        return;
      }
      if (msg.view && typeof msg.view === "object" && !Array.isArray(msg.view) && Object.keys(msg.view).length > 0) {
        invalidateSelectedDrive(driveId);
      }
    });
  }

  async function fetchJson(url, options) {
    const res = await fetch(url, {
      cache: "no-store",
      credentials: "same-origin",
      ...options,
      headers: {
        Accept: "application/json",
        ...(options && options.headers ? options.headers : {}),
      },
    });
    let data = null;
    try {
      data = await res.json();
    } catch (_) {
      data = null;
    }
    return { status: res.status, ok: res.ok, data };
  }

  async function loadDrivesList({ selectIfEmpty = false, preferredDriveId = null } = {}) {
    const seq = ++state.drivesListSeq;
    if (selectIfEmpty && state.drives.length === 0) {
      state.drivesLoading = true;
      state.drivesError = null;
      render();
    }

    let result;
    try {
      result = await fetchJson("/api/drives");
    } catch (_) {
      if (seq !== state.drivesListSeq) return;
      state.drivesLoading = false;
      if (state.drives.length === 0) {
        state.drivesError = "Could not reach /api/drives.";
      }
      render();
      return;
    }

    if (seq !== state.drivesListSeq) return;
    state.drivesLoading = false;

    if (!result.ok || !result.data || !Array.isArray(result.data.drives)) {
      if (state.drives.length === 0) {
        state.drivesError = `Could not load drives (HTTP ${result.status}).`;
      }
      render();
      return;
    }

    state.drivesError = null;
    state.drives = result.data.drives.filter(
      (d) => d && typeof d.id === "string" && d.id.length > 0
    );

    if (state.drives.length === 0) {
      closeDriveStream();
      state.selectedDriveId = null;
      state.driveData = null;
      state.selectedDecisionId = null;
      state.rowOrder = [];
      render();
      return;
    }

    if (selectIfEmpty && !state.selectedDriveId) {
      const hasPreferred =
        preferredDriveId && state.drives.some((d) => d.id === preferredDriveId);
      const nextId = hasPreferred ? preferredDriveId : pickDefaultDriveId(state.drives);
      await selectDrive(nextId);
      return;
    }

    if (state.selectedDriveId && !state.drives.some((d) => d.id === state.selectedDriveId)) {
      const nextId = pickDefaultDriveId(state.drives);
      await selectDrive(nextId);
      return;
    }

    renderHeader();
  }

  async function selectDrive(driveId) {
    if (!driveId || typeof driveId !== "string") return;

    if (state.driveAbort) {
      state.driveAbort.abort();
      state.driveAbort = null;
    }
    cancelPendingPageFetch();

    state.selectedDriveId = driveId;
    if (parseDriveHash(location.hash)) {
      history.replaceState(null, "", `#/drives/${encodeURIComponent(driveId)}`);
    }
    state.switcherOpen = false;
    state.showOlderDrives = false;
    state.driveData = null;
    state.driveError = null;
    state.driveLoading = true;
    state.rowOrder = [];
    state.selectedDecisionId = null;
    state.retainedAnswer = null;
    state.pendingRetry = null;
    state.notice = null;
    render();

    connectDriveStream(driveId);
    await fetchDrive(driveId, { preserveOrder: false, preserveScroll: false, preserveNotice: false });
  }

  async function fetchDrive(
    driveId,
    {
      preserveOrder = true,
      preserveScroll = true,
      preserveNotice = false,
      keepDecisionId = null,
      fromStream = false,
    } = {}
  ) {
    if (!driveId) return;

    if (state.driveAbort) {
      state.driveAbort.abort();
    }
    const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    state.driveAbort = controller;
    const seq = ++state.driveFetchSeq;
    const prevScrollY = preserveScroll ? window.scrollY : 0;
    const prevDecision = getSelectedDecision();
    const hadDriveError = Boolean(state.driveError);
    const wasDriveLoading = state.driveLoading;

    let result;
    try {
      result = await fetchJson(`/api/drives/${encodeURIComponent(driveId)}`, {
        signal: controller ? controller.signal : undefined,
      });
    } catch (err) {
      if (err && err.name === "AbortError") return;
      if (seq !== state.driveFetchSeq || driveId !== state.selectedDriveId) return;
      if (fromStream && state.driveData) return;
      state.driveLoading = false;
      if (!preserveNotice) {
        state.pendingRetry = null;
        state.notice = null;
      }
      state.driveError = "Could not load this drive. Check the preview server and try again.";
      render();
      return;
    }

    if (seq !== state.driveFetchSeq || driveId !== state.selectedDriveId) return;
    if (!result.ok || !result.data || typeof result.data !== "object") {
      if (fromStream && state.driveData) return;
      state.driveLoading = false;
      if (!preserveNotice) {
        state.pendingRetry = null;
        state.notice = null;
      }
      state.driveError =
        result.status === 404
          ? "This drive was not found in the preview."
          : `Could not load this drive (HTTP ${result.status}).`;
      render();
      return;
    }

    state.driveLoading = false;
    const rawDecisions = Array.isArray(result.data.decisions) ? result.data.decisions : [];
    const { ordered, order } = stabilizeOrder(rawDecisions, preserveOrder ? state.rowOrder : []);
    const hasPastList = Array.isArray(result.data.past_decisions);
    const pastDecisions = hasPastList
      ? result.data.past_decisions.map(normalizePastDecision).filter(Boolean)
      : [];
    state.driveError = null;
    state.driveData = { ...result.data, decisions: ordered, past_decisions: pastDecisions };
    state.rowOrder = order;

    const summary = state.drives.find((d) => d.id === driveId);
    if (summary) {
      summary.waiting = ordered.length;
      if (typeof result.data.name === "string" && result.data.name) summary.name = result.data.name;
      if (typeof result.data.state === "string") summary.state = result.data.state;
      if (typeof result.data.active === "boolean") summary.active = result.data.active;
    }

    const retained =
      state.retainedAnswer && state.retainedAnswer.drive === driveId ? state.retainedAnswer : null;
    const targetId = keepDecisionId || state.selectedDecisionId;
    const stillPresent = targetId ? ordered.find((d) => d.id === targetId) : null;
    let stayedOnSameDecision = false;

    if (
      !retained &&
      fromStream &&
      !hadDriveError &&
      !wasDriveLoading &&
      prevDecision &&
      stillPresent &&
      prevDecision.id === stillPresent.id &&
      sameDecision(prevDecision, stillPresent)
    ) {
      state.selectedDecisionId = stillPresent.id;
      renderHeader();
      renderWaitingList();
      renderContextCard();
      return;
    }

    if (!preserveNotice && !fromStream) {
      state.pendingRetry = null;
      state.notice = null;
    }

    if (retained) {
      const reopened = ordered.find((d) => d.id === retained.id) || null;
      if (reopened) {
        state.retainedAnswer = null;
        state.selectedDecisionId = reopened.id;
        stayedOnSameDecision = true;
      } else {
        const pastMatch = hasPastList ? pastDecisions.find((p) => p.id === retained.id) || null : null;
        const nextRetained = pastMatch
          ? {
              ...retained,
              title: pastMatch.title || retained.title,
              label: pastMatch.answer || retained.label,
              answer_seq: pastMatch.answer_seq ?? retained.answer_seq,
              undo_until: pastMatch.undo_until,
            }
          : hasPastList
            ? { ...retained, undo_until: null }
            : retained;
        const retainedUnchanged =
          nextRetained.title === retained.title &&
          nextRetained.label === retained.label &&
          nextRetained.answer_seq === retained.answer_seq &&
          nextRetained.undo_until === retained.undo_until &&
          canUndoRetained(nextRetained) === canUndoRetained(retained);
        state.retainedAnswer = nextRetained;
        state.selectedDecisionId = retained.id;
        stayedOnSameDecision = true;
        if (fromStream && !hadDriveError && !wasDriveLoading && retainedUnchanged) {
          renderHeader();
          renderWaitingList();
          renderContextCard();
          return;
        }
      }
    } else if (stillPresent) {
      state.selectedDecisionId = stillPresent.id;
      stayedOnSameDecision = true;
      if (
        !preserveNotice &&
        prevDecision &&
        prevDecision.id === stillPresent.id &&
        (prevDecision.revision !== stillPresent.revision ||
          prevDecision.title !== stillPresent.title ||
          !sameOptions(prevDecision.options, stillPresent.options))
      ) {
        state.pendingRetry = null;
        state.notice = {
          kind: "updated",
          text: "This decision updated on refresh — review the latest choices before answering.",
        };
      }
    } else if (ordered.length > 0) {
      state.selectedDecisionId = pickOldestKnownDecisionId(ordered);
      if (fromStream) {
        if (state.pendingRetry && state.pendingRetry.payload.id !== state.selectedDecisionId) {
          state.pendingRetry = null;
          if (state.notice && state.notice.kind === "error") state.notice = null;
        }
        if (state.notice && state.notice.kind === "updated") state.notice = null;
      }
    } else {
      const recentUndoable = pickRecentUndoablePast(pastDecisions);
      if (recentUndoable) {
        state.retainedAnswer = {
          drive: driveId,
          id: recentUndoable.id,
          decision: { id: recentUndoable.id, title: recentUndoable.title },
          title: recentUndoable.title,
          label: recentUndoable.answer,
          option_id: null,
          answer_seq: recentUndoable.answer_seq,
          undo_until: recentUndoable.undo_until,
        };
        state.selectedDecisionId = recentUndoable.id;
      } else {
        state.selectedDecisionId = null;
      }
      if (fromStream) {
        if (state.pendingRetry && state.pendingRetry.payload.id !== state.selectedDecisionId) {
          state.pendingRetry = null;
          if (state.notice && state.notice.kind === "error") state.notice = null;
        }
        if (state.notice && state.notice.kind === "updated") state.notice = null;
      }
    }

    render();
    ensureSelectedPageContent(getRetainedAnswer()?.decision || getSelectedDecision());

    if (preserveScroll && stayedOnSameDecision) {
      window.scrollTo(0, prevScrollY);
      if (getRetainedAnswer()) {
        scrollReceiptIntoView();
      }
    }
  }

  async function refreshCurrentDrive(driveId, opts = {}) {
    await Promise.all([
      fetchDrive(driveId, {
        preserveOrder: true,
        preserveScroll: opts.preserveScroll !== false,
        preserveNotice: Boolean(opts.preserveNotice),
        keepDecisionId: opts.keepDecisionId || null,
      }),
      loadDrivesList({ selectIfEmpty: false }),
    ]);
  }

  function readAnswerToken() {
    const meta = document.querySelector('meta[name="ccu-token"]');
    const raw = meta ? meta.getAttribute("content") : "";
    const token = typeof raw === "string" ? raw.trim() : "";
    if (!token || token === "{{token}}" || /[\r\n]/.test(token)) return "";
    return token;
  }

  function buildAuthJsonHeaders() {
    const headers = { "Content-Type": "application/json" };
    const token = readAnswerToken();
    if (token) headers["X-CCU-Token"] = token;
    return headers;
  }

  async function submitAnswer(decision, option, existingRetry = null) {
    if (state.inFlightSubmit) return;

    const boundOption = existingRetry ? null : normalizeOption(option);
    const driveId = state.selectedDriveId;
    const payload = existingRetry
      ? {
          drive: existingRetry.payload.drive,
          id: existingRetry.payload.id,
          option_id: existingRetry.payload.option_id,
          revision: existingRetry.payload.revision,
          request_id: existingRetry.payload.request_id,
        }
      : {
          drive: driveId,
          id: decision && decision.id,
          option_id: boundOption && boundOption.id,
          revision: decision && decision.revision,
          request_id: createRequestId(),
        };
    const pendingLabel = existingRetry
      ? existingRetry.label
      : boundOption
        ? boundOption.label
        : "";

    const allNonEmptyStrings =
      payload.drive &&
      payload.id &&
      payload.option_id &&
      payload.revision &&
      payload.request_id &&
      [payload.drive, payload.id, payload.option_id, payload.revision, payload.request_id].every(
        (v) => typeof v === "string" && v.length > 0
      );

    if (!allNonEmptyStrings) {
      state.notice = {
        kind: "error",
        text: "Cannot submit this decision because required fields are missing.",
      };
      render();
      return;
    }

    const sourceDecision =
      decision ||
      (state.driveData && Array.isArray(state.driveData.decisions)
        ? state.driveData.decisions.find((d) => d.id === payload.id) || null
        : null);
    const question =
      sourceDecision && typeof sourceDecision.title === "string" && sourceDecision.title
        ? sourceDecision.title
        : payload.id;

    state.inFlightSubmit = payload;
    state.switcherOpen = false;
    state.showOlderDrives = false;
    state.pendingRetry = null;
    state.notice = {
      kind: "pending",
      text: `Saving “${pendingLabel}” privately…`,
    };
    render();

    let result;
    try {
      result = await fetchJson("/api/answers", {
        method: "POST",
        headers: buildAuthJsonHeaders(),
        body: JSON.stringify(payload),
      });
    } catch (_) {
      if (state.selectedDriveId !== payload.drive) {
        finishSubmit(payload);
        return;
      }
      state.pendingRetry = { payload, label: pendingLabel };
      state.notice = {
        kind: "error",
        text: `Could not confirm private save for “${pendingLabel}”. Retry uses the same request ID so it will not double-save.`,
      };
      finishSubmit(payload);
      return;
    }

    if (state.selectedDriveId !== payload.drive) {
      finishSubmit(payload);
      return;
    }

    if (result.status === 200) {
      const serverLabel =
        result.data && typeof result.data.label === "string" && result.data.label.trim().length > 0
          ? result.data.label
          : "";
      const ack =
        result.data &&
        result.data.saved === true &&
        result.data.private === true &&
        Number.isInteger(result.data.receipt) &&
        result.data.option_id === payload.option_id &&
        serverLabel.length > 0;

      if (ack) {
        state.pendingRetry = null;
        state.retainedAnswer = {
          drive: payload.drive,
          id: payload.id,
          decision: sourceDecision ? { ...sourceDecision } : { id: payload.id, title: question },
          title: question,
          label: serverLabel,
          option_id: result.data.option_id,
          answer_seq: result.data.receipt,
          undo_until: undefined,
        };
        state.selectedDecisionId = payload.id;
        state.notice = {
          kind: "saved",
          text: `Saved privately for “${question}” — “${serverLabel}” (receipt #${result.data.receipt})`,
          receipt: result.data.receipt,
          option_id: result.data.option_id,
          label: serverLabel,
        };
        state.streamPendingDriveId = null;
        render();
        scrollReceiptIntoView();
        await refreshCurrentDrive(payload.drive, {
          preserveNotice: true,
          preserveScroll: true,
          keepDecisionId: payload.id,
        });
        finishSubmit(payload);
        if (state.selectedDriveId === payload.drive && getRetainedAnswer()?.id === payload.id) {
          scrollReceiptIntoView();
        }
        return;
      }

      state.pendingRetry = { payload, label: pendingLabel };
      state.notice = {
        kind: "error",
        text: `Private save acknowledgement was missing or mismatched for “${pendingLabel}”. Retry uses the same request ID.`,
      };
      finishSubmit(payload);
      return;
    }

    if (result.status === 409) {
      state.pendingRetry = null;
      const errCode = result.data && result.data.error;
      state.notice = {
        kind: "conflict",
        text:
          errCode === "conflict"
            ? "That request conflicted with a different answer. Refreshed — please review and choose again."
            : "This decision changed before your answer was saved. Latest version loaded — please choose again.",
      };
      state.streamPendingDriveId = null;
      render();
      await refreshCurrentDrive(payload.drive, {
        preserveNotice: true,
        preserveScroll: true,
        keepDecisionId: payload.id,
      });
      finishSubmit(payload);
      return;
    }

    if (result.status === 404) {
      state.pendingRetry = null;
      state.notice = {
        kind: "missing",
        text: "This decision is no longer waiting or could not be found. Drive refreshed.",
      };
      state.streamPendingDriveId = null;
      render();
      await refreshCurrentDrive(payload.drive, {
        preserveNotice: true,
        preserveScroll: true,
      });
      finishSubmit(payload);
      return;
    }

    if (result.status >= 400 && result.status < 500) {
      state.pendingRetry = null;
      state.notice = {
        kind: "error",
        text: `Answer was rejected (HTTP ${result.status}). Refresh and try again.`,
      };
      finishSubmit(payload);
      return;
    }

    state.pendingRetry = { payload, label: pendingLabel };
    state.notice = {
      kind: "error",
      text: `Server returned HTTP ${result.status} — private save not confirmed for “${pendingLabel}”. Retry uses the same request ID.`,
    };
    finishSubmit(payload);
  }

  async function submitUndo(retained) {
    if (state.inFlightSubmit || !retained) return;
    if (!isPositiveInt(retained.answer_seq) || !retained.drive || !retained.id) {
      state.notice = {
        kind: "error",
        text: "Cannot undo this decision because its receipt sequence is missing.",
      };
      render();
      return;
    }

    const payload = {
      drive: retained.drive,
      action: `undo:${retained.id}`,
      answer_seq: retained.answer_seq,
    };
    const flight = {
      undo: true,
      drive: retained.drive,
      id: retained.id,
      answer_seq: retained.answer_seq,
    };
    const title = retained.title || retained.id;
    const prevLabel = retained.label || "";

    state.inFlightSubmit = flight;
    state.switcherOpen = false;
    state.showOlderDrives = false;
    state.pendingRetry = null;
    state.notice = {
      kind: "pending",
      text: `Undoing “${prevLabel || title}”…`,
    };
    render();

    let result;
    try {
      result = await fetchJson("/act", {
        method: "POST",
        headers: buildAuthJsonHeaders(),
        body: JSON.stringify(payload),
      });
    } catch (_) {
      if (state.selectedDriveId !== flight.drive) {
        finishSubmit(flight);
        return;
      }
      state.notice = {
        kind: "error",
        text: `Could not confirm undo for “${title}”. Try again or refresh.`,
      };
      finishSubmit(flight);
      return;
    }

    if (state.selectedDriveId !== flight.drive) {
      finishSubmit(flight);
      return;
    }

    if (result.status === 200) {
      if (result.data && isPositiveInt(result.data.seq)) {
        state.retainedAnswer = null;
        state.notice = {
          kind: "undone",
          text: prevLabel
            ? `Undid “${prevLabel}” for “${title}” — choose again.`
            : `Undid answer for “${title}” — choose again.`,
        };
        state.streamPendingDriveId = null;
        render();
        await refreshCurrentDrive(flight.drive, {
          preserveNotice: true,
          preserveScroll: false,
          keepDecisionId: flight.id,
        });
        finishSubmit(flight);
        if (state.selectedDriveId === flight.drive) {
          focusDecisionTitle();
        }
        return;
      }
      state.notice = {
        kind: "error",
        text: `Undo acknowledgement was missing for “${title}”. Refresh and check the latest state.`,
      };
      finishSubmit(flight);
      return;
    }

    if (result.status === 409) {
      const d = result.data && typeof result.data === "object" ? result.data : {};
      const wonAnswer = nonEmptyText(d.answer);
      const wonSeq = isPositiveInt(d.answer_seq) ? d.answer_seq : null;
      if (wonAnswer && wonSeq !== null) {
        if (
          state.retainedAnswer &&
          state.retainedAnswer.drive === flight.drive &&
          state.retainedAnswer.id === flight.id
        ) {
          state.retainedAnswer = { ...state.retainedAnswer, label: wonAnswer, answer_seq: wonSeq };
        }
        state.notice = {
          kind: "conflict",
          text: `Did not undo — “${title}” already has a newer answer (“${wonAnswer}”, receipt #${wonSeq}). Refreshed.`,
        };
      } else if (Object.prototype.hasOwnProperty.call(d, "answer") && d.answer === null) {
        state.retainedAnswer = null;
        state.notice = {
          kind: "conflict",
          text: `“${title}” was already reopened. Refreshed.`,
        };
      } else {
        if (
          state.retainedAnswer &&
          state.retainedAnswer.drive === flight.drive &&
          state.retainedAnswer.id === flight.id
        ) {
          state.retainedAnswer = { ...state.retainedAnswer, undo_until: null };
        }
        const errText = nonEmptyText(d.error);
        state.notice = {
          kind: "conflict",
          text: errText
            ? `Could not undo “${title}” (${errText}). Refreshed.`
            : `Undo is no longer available for “${title}”. Refreshed.`,
        };
      }
      state.streamPendingDriveId = null;
      render();
      await refreshCurrentDrive(flight.drive, {
        preserveNotice: true,
        preserveScroll: true,
        keepDecisionId: flight.id,
      });
      finishSubmit(flight);
      return;
    }

    if (result.status === 401 || result.status === 403) {
      state.notice = {
        kind: "error",
        text: "Undo was not authorized; answer unchanged.",
      };
      finishSubmit(flight);
      return;
    }

    if (result.status >= 400 && result.status < 500) {
      state.notice = {
        kind: "error",
        text: `Undo was rejected (HTTP ${result.status}). Drive refreshed.`,
      };
      state.streamPendingDriveId = null;
      render();
      await refreshCurrentDrive(flight.drive, {
        preserveNotice: true,
        preserveScroll: true,
        keepDecisionId: flight.id,
      });
      finishSubmit(flight);
      return;
    }

    state.notice = {
      kind: "error",
      text: `Server returned HTTP ${result.status} — undo not confirmed for “${title}”. Try again or refresh.`,
    };
    finishSubmit(flight);
  }

  function buildSwitcherOption(drv, { isOlderTag = false } = {}) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "switcher-option";
    btn.dataset.driveId = drv.id;
    if (drv.id === state.selectedDriveId) {
      btn.setAttribute("aria-current", "true");
    }

    const nameSpan = document.createElement("span");
    nameSpan.className = "switcher-option-name";
    nameSpan.textContent = nonEmptyText(drv.name) || drv.id;
    btn.appendChild(nameSpan);

    const hasWaiting = isPositiveInt(drv.waiting);
    const isFinished = !isDriveActive(drv);
    if (hasWaiting || isOlderTag) {
      const meta = document.createElement("span");
      meta.className = "switcher-option-meta";
      if (hasWaiting && isFinished) {
        const fin = document.createElement("span");
        fin.className = "badge badge-secondary";
        fin.textContent = nonEmptyText(drv.state) || "Finished";
        meta.appendChild(fin);
      }
      if (hasWaiting) {
        const badge = document.createElement("span");
        badge.className = "badge badge-waiting";
        badge.textContent = `${drv.waiting} waiting`;
        meta.appendChild(badge);
      } else if (isOlderTag) {
        const badge = document.createElement("span");
        badge.className = "badge badge-secondary";
        badge.textContent = "Older";
        meta.appendChild(badge);
      }
      btn.appendChild(meta);
    }

    btn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      state.switcherOpen = false;
      state.showOlderDrives = false;
      if (drv.id !== state.selectedDriveId) {
        selectDrive(drv.id);
      } else {
        renderHeader();
      }
      el.driveSwitcher.focus();
    });
    return btn;
  }

  function renderHeader() {
    const activeSummary = state.drives.find((d) => d.id === state.selectedDriveId) || null;
    const driveName =
      nonEmptyText(state.driveData && state.driveData.name) ||
      nonEmptyText(activeSummary && activeSummary.name) ||
      (state.drivesLoading ? "Loading drive…" : "Private preview");

    el.driveName.textContent = driveName;

    if (summaryMod) {
      summaryMod.formatHeaderState(el.driveState, state.driveData, activeSummary);
    }

    const waitingNum =
      state.driveData && Array.isArray(state.driveData.decisions)
        ? state.driveData.decisions.length
        : activeSummary && typeof activeSummary.waiting === "number"
          ? activeSummary.waiting
          : null;

    if (typeof waitingNum === "number" && Number.isFinite(waitingNum)) {
      el.driveWaiting.textContent =
        waitingNum === 0 ? "0 waiting" : `${waitingNum} waiting`;
      el.driveWaiting.className =
        waitingNum > 0 ? "badge badge-waiting" : "badge badge-secondary";
      el.driveWaiting.hidden = false;
    } else {
      el.driveWaiting.textContent = "";
      el.driveWaiting.hidden = true;
    }

    el.driveSwitcherMenu.replaceChildren();
    if (state.drives.length === 0) {
      state.switcherOpen = false;
      state.showOlderDrives = false;
      el.driveSwitcherText.textContent = state.drivesLoading ? "Loading…" : "No drives";
      el.driveSwitcher.disabled = true;
      el.driveSwitcher.setAttribute("aria-expanded", "false");
      el.driveSwitcherMenu.hidden = true;
    } else {
      const currentDrv = activeSummary || state.drives[0];
      const labelName = nonEmptyText(currentDrv.name) || currentDrv.id;
      const w =
        typeof waitingNum === "number" && Number.isFinite(waitingNum)
          ? waitingNum
          : isPositiveInt(currentDrv.waiting)
            ? currentDrv.waiting
            : 0;
      el.driveSwitcherText.textContent = w > 0 ? `${labelName} (${w} waiting)` : labelName;

      const disabled = Boolean(state.inFlightSubmit);
      if (disabled) {
        state.switcherOpen = false;
        state.showOlderDrives = false;
      }
      el.driveSwitcher.disabled = disabled;
      el.driveSwitcher.setAttribute("aria-expanded", state.switcherOpen ? "true" : "false");
      el.driveSwitcherMenu.hidden = !state.switcherOpen;

      if (state.switcherOpen) {
        const { waiting, active, older } = partitionDrives(state.drives);
        for (const drv of waiting) {
          el.driveSwitcherMenu.appendChild(buildSwitcherOption(drv));
        }
        for (const drv of active) {
          el.driveSwitcherMenu.appendChild(buildSwitcherOption(drv));
        }

        const selectedOlder = older.find((d) => d.id === state.selectedDriveId) || null;
        if (!state.showOlderDrives) {
          if (selectedOlder) {
            el.driveSwitcherMenu.appendChild(
              buildSwitcherOption(selectedOlder, { isOlderTag: true })
            );
          }
          const hiddenOlder = older.filter((d) => d.id !== state.selectedDriveId);
          if (hiddenOlder.length > 0) {
            const olderBtn = document.createElement("button");
            olderBtn.id = "switcher-older-btn";
            olderBtn.type = "button";
            olderBtn.className = "switcher-older-btn";
            olderBtn.setAttribute("aria-expanded", "false");
            const label = document.createElement("span");
            label.textContent = `Older (${hiddenOlder.length})`;
            olderBtn.append(label, createChevronIcon());
            olderBtn.addEventListener("click", (ev) => {
              ev.stopPropagation();
              state.showOlderDrives = true;
              renderHeader();
              const nextBtn = document.getElementById("switcher-older-btn");
              if (nextBtn) nextBtn.focus();
            });
            el.driveSwitcherMenu.appendChild(olderBtn);
          }
        } else if (older.length > 0) {
          const olderBtn = document.createElement("button");
          olderBtn.id = "switcher-older-btn";
          olderBtn.type = "button";
          olderBtn.className = "switcher-older-btn";
          olderBtn.setAttribute("aria-expanded", "true");
          const label = document.createElement("span");
          label.textContent = `Older (${older.length})`;
          olderBtn.append(label, createChevronIcon());
          olderBtn.addEventListener("click", (ev) => {
            ev.stopPropagation();
            state.showOlderDrives = false;
            renderHeader();
            const nextBtn = document.getElementById("switcher-older-btn");
            if (nextBtn) {
              nextBtn.focus();
            } else {
              el.driveSwitcher.focus();
            }
          });
          el.driveSwitcherMenu.appendChild(olderBtn);

          const olderList = document.createElement("div");
          olderList.id = "switcher-older-list";
          olderList.className = "switcher-older-list";
          for (const drv of older) {
            olderList.appendChild(buildSwitcherOption(drv));
          }
          el.driveSwitcherMenu.appendChild(olderList);
        }
      }
    }

    el.refreshBtn.disabled = Boolean(state.inFlightSubmit) || state.drivesLoading;
  }

  function renderStatusBanner() {
    el.statusBanner.replaceChildren();
    if (!state.notice) {
      el.statusBanner.hidden = true;
      el.statusBanner.removeAttribute("data-kind");
      return;
    }

    el.statusBanner.hidden = false;
    el.statusBanner.setAttribute("data-kind", state.notice.kind);
    el.statusBanner.setAttribute(
      "role",
      state.notice.kind === "error" || state.notice.kind === "conflict" ? "alert" : "status"
    );

    const p = document.createElement("p");
    p.className = "status-text";
    p.textContent = state.notice.text;
    el.statusBanner.appendChild(p);

    if (state.pendingRetry && state.pendingRetry.payload.drive === state.selectedDriveId) {
      const actions = document.createElement("div");
      actions.className = "status-actions";

      const retryBtn = document.createElement("button");
      retryBtn.type = "button";
      retryBtn.className = "btn btn-primary btn-sm";
      retryBtn.textContent = "Retry same answer";
      retryBtn.disabled = Boolean(state.inFlightSubmit);
      retryBtn.addEventListener("click", () => {
        if (state.pendingRetry) {
          submitAnswer(null, null, state.pendingRetry);
        }
      });

      const refreshBtn = document.createElement("button");
      refreshBtn.type = "button";
      refreshBtn.className = "btn btn-outline btn-sm";
      refreshBtn.textContent = "Refresh drive";
      refreshBtn.disabled = Boolean(state.inFlightSubmit);
      refreshBtn.addEventListener("click", () => {
        state.pendingRetry = null;
        state.notice = null;
        refreshCurrentDrive(state.selectedDriveId, { preserveNotice: false });
      });

      actions.appendChild(retryBtn);
      actions.appendChild(refreshBtn);
      el.statusBanner.appendChild(actions);
    }
  }

  function renderDecisionCard() {
    el.decisionContent.replaceChildren();

    if (state.drivesError) {
      const box = document.createElement("div");
      box.className = "error-state";
      const h2 = document.createElement("h2");
      h2.className = "state-title";
      h2.textContent = "Unable to load drives";
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = state.drivesError;
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-primary";
      btn.textContent = "Try again";
      btn.addEventListener("click", () => loadDrivesList({ selectIfEmpty: true }));
      box.append(h2, p, btn);
      el.decisionContent.appendChild(box);
      return;
    }

    if (state.drivesLoading || state.driveLoading) {
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = "Loading drive…";
      el.decisionContent.appendChild(p);
      return;
    }

    if (state.drives.length === 0) {
      const box = document.createElement("div");
      box.className = "empty-state";
      const h2 = document.createElement("h2");
      h2.className = "state-title";
      h2.textContent = "No drives available";
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = "No drives are reported by this preview server yet.";
      box.append(h2, p);
      el.decisionContent.appendChild(box);
      return;
    }

    if (state.driveError) {
      const box = document.createElement("div");
      box.className = "error-state";
      const h2 = document.createElement("h2");
      h2.className = "state-title";
      h2.textContent = "Could not load drive";
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = state.driveError;
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn btn-primary";
      btn.textContent = "Try again";
      btn.addEventListener("click", () =>
        fetchDrive(state.selectedDriveId, { preserveOrder: false, preserveNotice: false })
      );
      box.append(h2, p, btn);
      el.decisionContent.appendChild(box);
      return;
    }

    const retained = getRetainedAnswer();
    const rawDecision = retained ? retained.decision : getSelectedDecision();
    if (!rawDecision) {
      const box = document.createElement("div");
      box.className = "empty-state";
      const h2 = document.createElement("h2");
      h2.className = "state-title";
      h2.textContent = "No decisions waiting";
      const p = document.createElement("p");
      p.className = "muted-state";
      const otherWaiting = state.drives.filter(
        (d) => d.id !== state.selectedDriveId && isPositiveInt(d.waiting)
      );
      p.textContent =
        otherWaiting.length > 0
          ? "This drive has no open decisions right now. Use the drive switcher above to check another drive."
          : "This drive has no open decisions waiting on you.";
      box.append(h2, p);
      el.decisionContent.appendChild(box);
      return;
    }
    const decision = resolveDecisionForRender(rawDecision);

    if (!retained) {
      const blockingCount = summaryMod
        ? summaryMod.getBlockingCount(decision)
        : isPositiveInt(decision.blocking)
          ? decision.blocking
          : 0;
      const hasBlocking = blockingCount > 0;
      const sinceLabel = formatSince(decision.since);
      if (hasBlocking || sinceLabel) {
        const meta = document.createElement("div");
        meta.className = "decision-meta";
        if (hasBlocking) {
          const blk = document.createElement("span");
          blk.className = "badge badge-blocking";
          blk.textContent = `Waiting for this decision (${blockingCount})`;
          meta.appendChild(blk);
        }
        if (sinceLabel) {
          const timeEl = document.createElement("time");
          timeEl.className = "decision-since";
          timeEl.dateTime = formatSinceIso(decision.since);
          timeEl.textContent = `Waiting since ${sinceLabel}`;
          meta.appendChild(timeEl);
        }
        el.decisionContent.appendChild(meta);
      }
    }

    const title = document.createElement("h2");
    title.className = "decision-title";
    title.tabIndex = -1;
    title.textContent =
      (retained && retained.title) ||
      (typeof decision.title === "string" && decision.title ? decision.title : decision.id);
    el.decisionContent.appendChild(title);

    const decisionLinks = decisionLinkMap(decision);
    const blockOpts = decisionLinks ? { links: decisionLinks } : undefined;
    const leadInfo = pickLeadBlocks(decision);
    if (leadInfo.leadBlocks.length > 0) {
      const leadEl = document.createElement("div");
      leadEl.className = "decision-lead";
      leadEl.appendChild(renderBlocks(leadInfo.leadBlocks, blockOpts));
      el.decisionContent.appendChild(leadEl);
    }

    const glance = pickGlance(decision, leadInfo.seenTexts);
    let glanceEl = null;
    if (glance) {
      const { hoistedStatusBlock: _hoisted, ...glanceBlock } = glance;
      const glanceFrag = renderBlocks([{ kind: "status", ...glanceBlock }], blockOpts);
      if (glanceFrag && glanceFrag.childNodes.length > 0) {
        glanceEl = document.createElement("div");
        glanceEl.className = "decision-glance";
        glanceEl.appendChild(glanceFrag);
        el.decisionContent.appendChild(glanceEl);
      }
    }

    const cardComparison = pickCardComparison(decision, leadInfo, glance);
    const picked = pickDecisionBlocks(decision, leadInfo, glance, cardComparison);
    let trialWrap = null;
    if (picked.trialBlocks.length > 0) {
      const trialFrag = renderBlocks(picked.trialBlocks, blockOpts);
      if (trialFrag && trialFrag.childNodes.length > 0) {
        trialWrap = document.createElement("section");
        trialWrap.className = "decision-trial";
        trialWrap.setAttribute("aria-label", "Interactive option trial");

        const trialHead = document.createElement("div");
        trialHead.className = "decision-trial-head";
        const trialTag = document.createElement("span");
        trialTag.className = "pb-eyebrow decision-trial-eyebrow";
        trialTag.textContent = "Try the options";
        const trialNote = document.createElement("span");
        trialNote.className = "decision-trial-note";
        trialNote.textContent = "Interactive trial — exploring here does not submit your answer";
        trialHead.append(trialTag, trialNote);

        trialWrap.append(trialHead, trialFrag);
        el.decisionContent.appendChild(trialWrap);
      }
    }

    const optionsBlock = findOptionsBlock(decision);
    const recommended =
      typeof decision.recommended === "string" && decision.recommended.length > 0
        ? decision.recommended
        : optionsBlock && nonEmptyText(optionsBlock.recommended)
          ? optionsBlock.recommended
          : null;

    const options = normalizeOptions(decision.options);

    const reason =
      nonEmptyText(decision.reason) || (optionsBlock ? nonEmptyText(optionsBlock.reason) : "");
    const pickWrap = document.createElement("div");
    pickWrap.className = "decision-pick";

    if (retained) {
      const receiptBox = document.createElement("div");
      receiptBox.className = "decision-receipt";
      receiptBox.dataset.decisionId = retained.id;
      if (isPositiveInt(retained.answer_seq)) {
        receiptBox.dataset.answerSeq = String(retained.answer_seq);
      }
      receiptBox.setAttribute("role", "status");

      const copy = document.createElement("div");
      copy.className = "decision-receipt-copy";

      const badge = document.createElement("span");
      badge.className = "badge badge-saved";
      badge.textContent = "Answered";
      copy.appendChild(badge);

      const text = document.createElement("p");
      text.className = "decision-receipt-text";
      const answerEl = document.createElement("strong");
      answerEl.className = "decision-receipt-label";
      answerEl.textContent = retained.label;
      text.appendChild(answerEl);
      if (isPositiveInt(retained.answer_seq)) {
        const seqEl = document.createElement("span");
        seqEl.className = "decision-receipt-seq";
        seqEl.textContent = ` (receipt #${retained.answer_seq})`;
        text.appendChild(seqEl);
      }
      copy.appendChild(text);
      receiptBox.appendChild(copy);

      if (canUndoRetained(retained)) {
        const undoBtn = document.createElement("button");
        undoBtn.type = "button";
        undoBtn.className = "btn btn-outline btn-sm decision-undo-btn";
        undoBtn.dataset.undo = retained.id;
        undoBtn.dataset.answerSeq = String(retained.answer_seq);
        const undoingThis = Boolean(
          state.inFlightSubmit &&
            state.inFlightSubmit.undo &&
            state.inFlightSubmit.drive === retained.drive &&
            state.inFlightSubmit.id === retained.id
        );
        undoBtn.textContent = undoingThis ? "Undoing…" : "Undo";
        if (undoingThis) undoBtn.dataset.pending = "true";
        undoBtn.disabled = Boolean(state.inFlightSubmit);
        undoBtn.addEventListener("click", () => submitUndo(retained));
        receiptBox.appendChild(undoBtn);
      }

      pickWrap.appendChild(receiptBox);
    }

    if (!retained && reason) {
      const recBox = document.createElement("div");
      recBox.className = "decision-recommendation";
      const recHeader = document.createElement("div");
      recHeader.className = "recommendation-header";
      const recTag = document.createElement("span");
      recTag.className = "badge badge-recommended";
      recTag.textContent = "Recommended";
      recHeader.appendChild(recTag);
      if (recommended) {
        const recChoice = document.createElement("span");
        recChoice.className = "recommendation-choice";
        recChoice.textContent = recommended;
        recHeader.appendChild(recChoice);
      }
      const recReason = document.createElement("p");
      recReason.className = "recommendation-reason";
      appendRichText(recReason, reason, decisionLinks);
      recBox.append(recHeader, recReason);
      pickWrap.appendChild(recBox);
    }

    if (!retained && options.length === 0) {
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = "No answer options are available for this decision.";
      pickWrap.appendChild(p);
    } else if (!retained) {
      const section = document.createElement("div");
      section.className = "options-section";

      const prompt = document.createElement("p");
      prompt.className = "options-prompt";
      prompt.id = "options-prompt";
      prompt.textContent = trialWrap
        ? "Ready to decide? Tap an option to answer"
        : "Tap an option to answer";
      section.appendChild(prompt);

      const group = document.createElement("div");
      group.className = "options-group";
      group.setAttribute("role", "group");
      group.setAttribute("aria-labelledby", "options-prompt");

      const lockedForRetry = Boolean(
        state.pendingRetry &&
          state.pendingRetry.payload.drive === state.selectedDriveId &&
          state.pendingRetry.payload.id === decision.id
      );
      const submittingThis = Boolean(
        state.inFlightSubmit &&
          !state.inFlightSubmit.undo &&
          state.inFlightSubmit.drive === state.selectedDriveId &&
          state.inFlightSubmit.id === decision.id
      );

      for (let idx = 0; idx < options.length; idx += 1) {
        const option = options[idx];
        const item = document.createElement("div");
        item.className = "option-item";
        item.dataset.optionId = option.id;
        item.dataset.choice = option.label;

        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "option-btn";
        btn.dataset.optionId = option.id;
        btn.dataset.choice = option.label;
        btn.setAttribute("aria-pressed", "false");

        const isRecommended = recommended !== null && option.label === recommended;
        if (isRecommended) {
          item.dataset.recommended = "true";
          btn.dataset.recommended = "true";
        }

        const isPendingThisOption =
          submittingThis &&
          state.notice &&
          state.notice.kind === "pending" &&
          state.inFlightSubmit.option_id === option.id;
        if (isPendingThisOption) {
          btn.dataset.pending = "true";
        }

        btn.disabled = Boolean(state.inFlightSubmit) || lockedForRetry;

        const labelSpan = document.createElement("span");
        labelSpan.className = "option-label";
        labelSpan.textContent = option.label;
        btn.appendChild(labelSpan);

        if (isRecommended || isPendingThisOption) {
          const tags = document.createElement("span");
          tags.className = "option-tags";
          if (isRecommended) {
            const recBadge = document.createElement("span");
            recBadge.className = "badge badge-recommended";
            recBadge.textContent = "Recommended";
            tags.appendChild(recBadge);
          }
          if (isPendingThisOption) {
            const pend = document.createElement("span");
            pend.className = "option-pending-label";
            pend.textContent = "Saving…";
            tags.appendChild(pend);
          }
          btn.appendChild(tags);
        }

        btn.addEventListener("click", () => submitAnswer(decision, option));
        item.appendChild(btn);

        const consequence = getOptionNote(decision, option, optionsBlock, cardComparison.hasTable);
        if (consequence) {
          const cId = `option-consequence-${idx}`;
          btn.setAttribute("aria-describedby", cId);
          const cEl = document.createElement("p");
          cEl.id = cId;
          cEl.className = "option-consequence";
          appendRichText(cEl, consequence, decisionLinks);
          item.appendChild(cEl);
        }

        group.appendChild(item);
      }

      section.appendChild(group);
      pickWrap.appendChild(section);
    }
    el.decisionContent.appendChild(pickWrap);

    const blockersEl = summaryMod ? summaryMod.renderDecisionBlockers(decision) : null;
    if (blockersEl) {
      el.decisionContent.appendChild(blockersEl);
    }

    let comparisonWrap = null;
    if (cardComparison.blocks.length > 0) {
      const cmpFrag = renderBlocks(cardComparison.blocks, blockOpts);
      if (cmpFrag && cmpFrag.childNodes.length > 0) {
        comparisonWrap = document.createElement("section");
        comparisonWrap.className = "decision-comparison";
        comparisonWrap.setAttribute("aria-label", cardComparison.title);

        const cmpHead = document.createElement("div");
        cmpHead.className = "decision-comparison-head";
        const cmpTag = document.createElement("span");
        cmpTag.className = "pb-eyebrow decision-comparison-eyebrow";
        cmpTag.textContent = "Card comparison";
        const cmpTitle = document.createElement("h3");
        cmpTitle.className = "pb-block-title";
        cmpTitle.textContent = cardComparison.title;
        cmpHead.append(cmpTag, cmpTitle);

        comparisonWrap.append(cmpHead, cmpFrag);
        el.decisionContent.appendChild(comparisonWrap);
      }
    }

    let blocksWrap = null;
    if (picked.blocks.length > 0) {
      const blocksFrag = renderBlocks(picked.blocks, blockOpts);
      if (blocksFrag && blocksFrag.childNodes.length > 0) {
        blocksWrap = document.createElement("div");
        blocksWrap.className = "decision-blocks";
        blocksWrap.dataset.source = picked.source;
        if (comparisonWrap && picked.source === "page_blocks") {
          const detailsTag = document.createElement("span");
          detailsTag.className = "pb-eyebrow decision-details-eyebrow";
          detailsTag.textContent = "Page details";
          blocksWrap.appendChild(detailsTag);
        }
        blocksWrap.appendChild(blocksFrag);
      }
    }

    // Rendered blocks carry the explanation and evidence; the legacy fields would repeat them.
    const native = Boolean(
      blocksWrap || comparisonWrap || trialWrap || leadInfo.leadBlocks.length > 0 || glanceEl
    );
    const explanation = native ? "" : nonEmptyText(decision.explanation);
    if (explanation) {
      const expEl = document.createElement("p");
      expEl.className = "decision-explanation";
      appendRichText(expEl, explanation, decisionLinks);
      el.decisionContent.appendChild(expEl);
    }

    if (blocksWrap) el.decisionContent.appendChild(blocksWrap);

    const tables = native ? [] : normalizeTables(decision.tables);
    if (tables.length > 0) {
      const tablesWrap = document.createElement("div");
      tablesWrap.className = "evidence-tables";
      for (const tbl of tables) {
        const scroller = document.createElement("div");
        scroller.className = "evidence-table-wrap";
        scroller.tabIndex = 0;
        scroller.setAttribute("role", "region");
        scroller.setAttribute("aria-label", "Decision evidence table");

        const tableEl = document.createElement("table");
        tableEl.className = "evidence-table";

        if (tbl.hasCols) {
          const thead = document.createElement("thead");
          const tr = document.createElement("tr");
          for (let i = 0; i < tbl.colCount; i += 1) {
            const th = document.createElement("th");
            th.scope = "col";
            th.textContent = tbl.cols[i] || "";
            tr.appendChild(th);
          }
          thead.appendChild(tr);
          tableEl.appendChild(thead);
        }

        const tbody = document.createElement("tbody");
        for (const row of tbl.rows) {
          const tr = document.createElement("tr");
          for (let i = 0; i < tbl.colCount; i += 1) {
            const td = document.createElement("td");
            const colLabel = tbl.hasCols ? nonEmptyText(tbl.cols[i]) : "";
            if (colLabel) {
              const lbl = document.createElement("span");
              lbl.className = "evidence-cell-label";
              lbl.textContent = colLabel;
              td.appendChild(lbl);
            }
            const val = document.createElement("span");
            val.className = "evidence-cell-value";
            appendRichText(val, row[i] || "", decisionLinks);
            td.appendChild(val);
            tr.appendChild(td);
          }
          tbody.appendChild(tr);
        }
        tableEl.appendChild(tbody);
        scroller.appendChild(tableEl);
        tablesWrap.appendChild(scroller);
      }
      el.decisionContent.appendChild(tablesWrap);
    }

    if (isValidPageUrl(decision.page_url)) {
      const links = document.createElement("div");
      links.className = "decision-links";
      const link = document.createElement("a");
      link.className = "decision-page-link";
      link.href = decision.page_url;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      link.textContent = "Open read-only decision page";
      links.appendChild(link);
      el.decisionContent.appendChild(links);
    }
  }

  function renderWaitingList() {
    el.waitingList.replaceChildren();

    if (state.drivesError || state.driveError || (!state.drivesLoading && state.drives.length === 0)) {
      el.waitingCard.hidden = true;
      return;
    }

    el.waitingCard.hidden = false;
    const decisions =
      state.driveData && Array.isArray(state.driveData.decisions) ? state.driveData.decisions : [];
    el.waitingCount.textContent = String(decisions.length);

    if (state.drivesLoading || state.driveLoading) {
      const li = document.createElement("li");
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = "Loading…";
      li.appendChild(p);
      el.waitingList.appendChild(li);
      return;
    }

    if (decisions.length === 0) {
      const li = document.createElement("li");
      const p = document.createElement("p");
      p.className = "muted-state";
      p.textContent = "None waiting.";
      li.appendChild(p);
      el.waitingList.appendChild(li);
      return;
    }

    for (const dec of decisions) {
      const li = document.createElement("li");
      const item = document.createElement("button");
      item.type = "button";
      item.className = "waiting-item";
      item.dataset.decisionId = dec.id;
      const isSelected = !getRetainedAnswer() && dec.id === state.selectedDecisionId;
      if (isSelected) {
        item.setAttribute("aria-current", "true");
      }
      item.disabled = Boolean(state.inFlightSubmit);

      const titleSpan = document.createElement("span");
      titleSpan.className = "waiting-item-title";
      titleSpan.textContent = typeof dec.title === "string" && dec.title ? dec.title : dec.id;
      item.appendChild(titleSpan);

      const blockingCount = summaryMod
        ? summaryMod.getBlockingCount(dec)
        : isPositiveInt(dec.blocking)
          ? dec.blocking
          : 0;
      const hasBlocking = blockingCount > 0;
      const sinceText = formatSince(dec.since);
      if (hasBlocking || sinceText) {
        const meta = document.createElement("span");
        meta.className = "waiting-item-meta";
        if (hasBlocking) {
          const b = document.createElement("span");
          b.className = "waiting-item-blocking";
          b.textContent = `Waiting for this decision (${blockingCount})`;
          meta.appendChild(b);
        }
        if (sinceText) {
          const s = document.createElement("span");
          s.textContent = sinceText;
          meta.appendChild(s);
        }
        item.appendChild(meta);
      }

      item.addEventListener("click", () => {
        if (state.inFlightSubmit) return;
        if (!getRetainedAnswer() && dec.id === state.selectedDecisionId) {
          focusDecisionTitle();
          return;
        }
        state.retainedAnswer = null;
        state.selectedDecisionId = dec.id;
        state.pendingRetry = null;
        state.notice = null;
        render();
        ensureSelectedPageContent(dec);
        focusDecisionTitle();
      });

      li.appendChild(item);
      el.waitingList.appendChild(li);
    }
  }

  function renderContextCard() {
    if (!summaryMod) return;
    summaryMod.renderDriveSummary({
      cardEl: el.contextCard,
      spendEl: el.contextSpend,
      bodyEl: el.contextBody,
      driveData: state.driveData,
      loading: state.driveLoading,
      error: state.driveError,
    });
  }

  function render() {
    renderHeader();
    renderStatusBanner();
    renderDecisionCard();
    renderWaitingList();
    renderContextCard();
  }

  el.driveSwitcher.addEventListener("click", (ev) => {
    ev.stopPropagation();
    if (el.driveSwitcher.disabled) return;
    state.switcherOpen = !state.switcherOpen;
    if (!state.switcherOpen) {
      state.showOlderDrives = false;
    }
    renderHeader();
  });

  document.addEventListener("click", (ev) => {
    if (!state.switcherOpen) return;
    const path = typeof ev.composedPath === "function" ? ev.composedPath() : [];
    const inside =
      el.switcherField &&
      (path.includes(el.switcherField) ||
        (ev.target instanceof Node && el.switcherField.contains(ev.target)));
    if (!inside) {
      state.switcherOpen = false;
      state.showOlderDrives = false;
      renderHeader();
    }
  });

  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape" && state.switcherOpen) {
      state.switcherOpen = false;
      state.showOlderDrives = false;
      renderHeader();
      el.driveSwitcher.focus();
    }
  });

  el.refreshBtn.addEventListener("click", () => {
    if (state.inFlightSubmit) return;
    state.switcherOpen = false;
    state.showOlderDrives = false;
    if (!state.selectedDriveId) {
      loadDrivesList({ selectIfEmpty: true });
    } else {
      connectDriveStream(state.selectedDriveId);
      refreshCurrentDrive(state.selectedDriveId, { preserveNotice: false });
    }
  });

  function takeTestApprovalToken() {
    if (window !== window.top) return "";
    const raw = window.__ccuTestApprovalToken;
    try {
      delete window.__ccuTestApprovalToken;
    } catch (_) {}
    return typeof raw === "string" && raw.trim() && !/[\r\n]/.test(raw) ? raw.trim() : "";
  }

  function approveButton(url, head, status, route, token) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "option-btn approval-approve";
    btn.textContent = "Approve";
    const payload = { action: "approve", head, request_id: createRequestId() };
    btn.addEventListener("click", async () => {
      btn.disabled = true;
      status.textContent = `Approving head ${head.slice(0, 12)}…`;
      let result;
      try {
        result = await fetchJson(url, {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-CCU-Token": token },
          body: JSON.stringify(payload),
        });
      } catch (_) {
        result = { status: 0, data: null };
      }
      const r = result.data;
      if (result.status === 200 && r && r.approved === true && r.action === "approve" && r.request_id === payload.request_id && r.head === head) {
        btn.remove();
        status.textContent = `Approved head ${head.slice(0, 12)}.`;
        return;
      }
      if (result.status === 409) {
        loadApproval(...route, "This pull request changed before your approval. Review the new head, then approve again.", token);
        return;
      }
      if (result.status === 404) {
        btn.remove();
        status.textContent = "No longer open in this lane; nothing was approved.";
        return;
      }
      if (result.status === 401 || result.status === 403) {
        btn.remove();
        status.textContent = "Approval not authorized; nothing was approved.";
        return;
      }
      btn.disabled = false;
      btn.textContent = "Retry approval";
      status.textContent = "Approval not confirmed. Retry sends the same request, so it cannot approve twice.";
    });
    return btn;
  }

  function safeDecode(raw) {
    try {
      return decodeURIComponent(raw);
    } catch (_) {
      return raw;
    }
  }

  function parseApprovalRoute(hash) {
    const m = String(hash || "").match(
      /^#\/drives\/([^/?#]+)\/lanes\/([^/?#]+)\/approval\?id=([^&#]+)$/
    );
    return m ? m.slice(1) : null;
  }

  function parseDriveHash(hash) {
    const m = String(hash || "").match(/^#\/drives\/([^/?#]+)\/?$/);
    return m ? safeDecode(m[1]) : null;
  }

  function createApprovalBackLink(driveId, driveTitle = "") {
    const link = document.createElement("a");
    link.className = "approval-back-link";
    link.href = `#/drives/${encodeURIComponent(driveId)}`;
    link.textContent = driveTitle ? `← Back to ${driveTitle}` : "← Back to drive";
    return link;
  }

  let approvalSeq = 0;

  async function loadApproval(drive, lane, id, notice = "", token = "") {
    const seq = ++approvalSeq;
    closeDriveStream();
    if (state.driveAbort) {
      state.driveAbort.abort();
      state.driveAbort = null;
    }
    cancelPendingPageFetch();
    state.drivesListSeq += 1;
    state.driveFetchSeq += 1;
    document.querySelector(".drive-controls").hidden = true;
    document.getElementById("rail").hidden = true;
    el.driveState.hidden = true;
    el.driveWaiting.hidden = true;
    el.statusBanner.hidden = true;
    const driveId = safeDecode(drive);
    const laneId = safeDecode(lane);
    const prId = safeDecode(id);
    const url = `/api/drives/${encodeURIComponent(driveId)}/lanes/${encodeURIComponent(laneId)}/approval?id=${encodeURIComponent(prId)}`;
    let result;
    try {
      result = await fetchJson(url);
    } catch (_) {
      result = { ok: false, status: 0, data: null };
    }
    if (seq !== approvalSeq) return;
    const box = document.createElement("div");
    const h2 = document.createElement("h2");
    const p = document.createElement("p");
    p.className = "muted-state";
    if (!result.ok || !result.data) {
      box.className = "empty-state";
      h2.className = "state-title";
      el.driveName.textContent = "Approval";
      h2.textContent = result.status === 404 ? "Not open in this lane" : "Could not load this approval";
      p.textContent = result.status === 404 ? "It may be closed, or belong to another lane." : `HTTP ${result.status || "unreachable"}`;
      box.append(createApprovalBackLink(driveId), h2, p);
      el.decisionContent.replaceChildren(box);
      return;
    }
    const a = result.data;
    el.driveName.textContent = a.lane_title;
    h2.className = "decision-title approval-title";
    h2.textContent = a.title;
    const wrap = document.createElement("div");
    wrap.className = "evidence-table-wrap";
    const table = document.createElement("table");
    table.className = "evidence-table approval-facts";
    const tbody = table.createTBody();
    for (const [k, v] of [["Pull request", a.id], ["Head", a.head.slice(0, 12)], ["Checks", a.checks]]) {
      const row = tbody.insertRow();
      row.insertCell().textContent = k;
      row.insertCell().textContent = v;
    }
    wrap.appendChild(table);
    const backDrive = nonEmptyText(a.drive_id) || driveId;
    const backTitle = nonEmptyText(a.drive_title) || nonEmptyText(a.drive_name);
    box.append(createApprovalBackLink(backDrive, backTitle), h2, wrap);
    const canApprove = Array.isArray(a.actions) && a.actions.includes("approve") && typeof a.head === "string" && a.head;
    if (canApprove && token) {
      p.setAttribute("role", "status");
      p.textContent = notice;
      box.append(approveButton(url, a.head, p, [drive, lane, id], token));
    } else if (canApprove) {
      p.textContent = notice || "Read only: approval authorization is required.";
    } else {
      p.textContent = notice || "Read only: approving from here is not wired yet.";
    }
    box.append(p);
    el.decisionContent.replaceChildren(box);
  }

  const testApprovalToken = takeTestApprovalToken();

  function applyRoute() {
    const approvalRoute = parseApprovalRoute(location.hash);
    if (approvalRoute) {
      loadApproval(...approvalRoute, "", testApprovalToken);
      return;
    }
    approvalSeq += 1;
    document.querySelector(".drive-controls").hidden = false;
    document.getElementById("rail").hidden = false;
    const requestedDrive = parseDriveHash(location.hash);
    if (state.drives.length > 0) {
      const target =
        requestedDrive && state.drives.some((d) => d.id === requestedDrive)
          ? requestedDrive
          : state.selectedDriveId || pickDefaultDriveId(state.drives);
      if (target) selectDrive(target);
      return;
    }
    loadDrivesList({ selectIfEmpty: true, preferredDriveId: requestedDrive });
  }

  window.addEventListener("pagehide", closeDriveStream);
  window.addEventListener("hashchange", applyRoute);
  applyRoute();
})();
