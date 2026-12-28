/** Isolated page block renderer matching cc-unichat ccu page blocks and sandbox contract. */

const SVG_NS = "http://www.w3.org/2000/svg";
const PALETTE = [
  "#266b5c",
  "#2a78d6",
  "#eb6834",
  "#d99200",
  "#6250d6",
  "#d94645",
  "#1baf7a",
  "#c85b8e",
];

const VALID_TONES = new Set(["plain", "info", "good", "warn", "bad"]);
const PAGE_ID_RE = /^page-dec-([0-9]+)$/;
// Same-origin relative paths, as the daemon sends page_url and {/path|label} links.
const RELATIVE_PATH_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~\/-]*$/;
const SCHEME_PREFIX_RE = /^[a-zA-Z][a-zA-Z0-9+.-]*:/;
const SAFE_DATA_IMAGE_RE =
  /^data:image\/(?:png|jpeg|jpg|gif|webp|avif)(?:;[a-z0-9.+-]+=[a-z0-9.+-]+)*(?:;base64)?,/i;

const KEYWORDS = new Set([
  "async", "await", "break", "case", "catch", "class", "const", "continue",
  "def", "default", "defer", "elif", "else", "enum", "export", "extends",
  "false", "finally", "fn", "for", "from", "func", "function", "go", "if",
  "impl", "import", "in", "interface", "let", "loop", "match", "mod",
  "module", "new", "nil", "none", "null", "package", "pass", "pub", "raise",
  "return", "select", "self", "struct", "switch", "table", "test", "throw",
  "true", "try", "type", "typeof", "undefined", "use", "var", "where",
  "while", "with", "yield", "SELECT", "FROM", "WHERE", "JOIN", "INSERT",
  "INTO", "VALUES", "UPDATE", "SET", "DELETE", "CREATE", "TABLE", "INDEX",
  "GROUP", "BY", "ORDER", "LIMIT", "AND", "OR", "NOT", "AS", "ON",
]);

const CODE_TOKEN_RE =
  /("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`|\/\/[^\n]*|#[^\n]*|--[^\n]*|\b\d+(?:\.\d+)?\b|\b[A-Za-z_]\w*\b)/g;

const INLINE_TOKEN_RE =
  /`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|<(https?:\/\/[^|>\s]+)\|([^>\r\n]+)>|<(https?:\/\/[^|>\s]+)>|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)|(https?:\/\/[^\s<>|]*[^\s<>|.,;:!?)\]'"`])/g;

const EMPHASIS_RE =
  /\*\*([^*\n]+)\*\*|__([^_\n]+)__|(?<=^|[\s(])\*([^*\n]+)\*(?=[\s).,;:!?]|$)|(?<=^|[\s(])_([^_\n]+)_(?=[\s).,;:!?]|$)|~~([^~\n]+)~~/g;

// Aligned with yasyf/cc-ui src/lib/custom.ts CUSTOM_CSP and KIT_CSS
const CUSTOM_CSP =
  "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:";

const KIT_CSS = `
:root{--bg:#ffffff;--panel:#f4f4f5;--ink:#18181b;--ink-2:#3f3f46;--muted:#71717a;--line:#e4e4e7;--accent:#266b5c;--accent-soft:#eaf3ee;--warn:#a66a1d;--bad:#b23f2c;--good:#246b4d;font:14px/1.5 ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;color:var(--ink)}
@media(prefers-color-scheme:dark){:root{--bg:#18181b;--panel:#27272a;--ink:#fafafa;--ink-2:#d4d4d8;--muted:#a1a1aa;--line:rgba(255,255,255,.14);--accent:#4fd1a5;--accent-soft:rgba(79,209,165,.14);--warn:#f59e0b;--bad:#f87171;--good:#34d399}}
*{box-sizing:border-box}
html,body{margin:0;padding:0;background:transparent;color:var(--ink);overflow-x:hidden;max-width:100%}
body{padding:8px;min-width:0}
p:last-child{margin-bottom:0}
button,input,select,textarea{font:inherit;color:inherit}
button{cursor:pointer}
.kit-btn{padding:6px 12px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--ink);font-weight:600}
.kit-btn.primary{border-color:var(--accent);background:var(--accent);color:#fff}
.kit-card{display:grid;gap:6px;padding:12px 14px;border:1px solid var(--line);border-radius:10px;background:var(--bg)}
.kit-ring{display:inline-grid;justify-items:center;gap:4px;margin:0}
.kit-ring svg{width:64px;height:64px;transform:rotate(-90deg)}
.kit-ring circle{fill:none;stroke:var(--line);stroke-width:6}
.kit-ring circle.done{stroke:var(--accent);stroke-linecap:round;transition:stroke-dasharray .4s ease}
.kit-ring figcaption{color:var(--muted);font-size:12px}
.kit-ring b{color:var(--ink);font-size:15px}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important}}
`.trim();

const MIN_FRAME_HEIGHT = 80;
const DEFAULT_FRAME_HEIGHT = 220;
const MAX_FRAME_HEIGHT = 2400;

let frameSeq = 0;
const activeFrames = new Map();
let messageListenerBound = false;

function nonEmptyText(value) {
  return typeof value === "string" ? value.trim() : "";
}

function normalizeTone(tone, fallback = "plain") {
  return typeof tone === "string" && VALID_TONES.has(tone) ? tone : fallback;
}

function statusTone(status) {
  const s = String(status || "").toLowerCase();
  if (s === "done" || s === "merged" || s === "live" || s === "good" || s === "passed" || s === "ok") {
    return "good";
  }
  if (s === "failed" || s === "bad" || s === "blocked" || s === "error" || s === "fail") {
    return "bad";
  }
  if (s === "held" || s === "waiting" || s === "warn" || s === "ask") {
    return "warn";
  }
  if (s === "working" || s === "running" || s === "info" || s === "planned") {
    return "info";
  }
  return "plain";
}

function urlLabel(raw) {
  const pr = raw.match(/^https:\/\/github\.com\/[\w.-]+\/([\w.-]+)\/pull\/(\d+)/);
  if (pr) return `${pr[1]}#${pr[2]}`;
  const commit = raw.match(/^https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/commit\/(\w{7})/);
  if (commit) return `commit ${commit[1]}`;
  try {
    return new URL(raw).hostname;
  } catch (_) {
    return raw;
  }
}

function resolveSafeHref(raw) {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (
    !trimmed ||
    /[\u0000-\u001f\u007f\\"'<>]/.test(trimmed) ||
    /\s/.test(trimmed) ||
    trimmed.startsWith("//")
  ) {
    return null;
  }
  const pageMatch = trimmed.match(PAGE_ID_RE);
  if (pageMatch) return `/api/pages/page-dec-${pageMatch[1]}`;
  if (RELATIVE_PATH_RE.test(trimmed) && !trimmed.split("/").includes("..")) return trimmed;
  if (SCHEME_PREFIX_RE.test(trimmed)) {
    try {
      const parsed = new URL(trimmed);
      if (parsed.protocol === "https:" && !parsed.username && !parsed.password) {
        return parsed.href;
      }
    } catch (_) {
      return null;
    }
    return null;
  }
  return null;
}

function hasLinkMap(links) {
  return Boolean(links) && typeof links === "object" && !Array.isArray(links);
}

export function resolveLinkTarget(target, links = null) {
  if (!hasLinkMap(links)) return resolveSafeHref(target);
  if (!Object.prototype.hasOwnProperty.call(links, target)) return null;
  const dest = links[target];
  return typeof dest === "string" ? resolveSafeHref(dest) : null;
}

function resolveSafeImageSrc(raw) {
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed || /[\u0000-\u001f\u007f\\]/.test(trimmed) || trimmed.startsWith("//")) {
    return null;
  }
  if (SAFE_DATA_IMAGE_RE.test(trimmed)) return trimmed;
  if (trimmed.startsWith("/") && !SCHEME_PREFIX_RE.test(trimmed)) return trimmed;
  return null;
}

function createSafeLink(href, label, extraClass = "") {
  const a = document.createElement("a");
  a.className = extraClass ? `inline-page-link ${extraClass}` : "inline-page-link";
  a.href = href;
  a.target = "_blank";
  a.rel = "noopener noreferrer";
  a.textContent = label;
  return a;
}

function appendEmphasisText(container, text) {
  if (!text) return;
  let last = 0;
  EMPHASIS_RE.lastIndex = 0;
  let m;
  while ((m = EMPHASIS_RE.exec(text)) !== null) {
    if (m.index > last) {
      container.appendChild(document.createTextNode(text.slice(last, m.index)));
    }
    let tag = null;
    let body = "";
    if (m[1] !== undefined || m[2] !== undefined || m[3] !== undefined) {
      tag = "strong";
      body = m[1] ?? m[2] ?? m[3] ?? "";
    } else if (m[4] !== undefined) {
      tag = "em";
      body = m[4];
    } else if (m[5] !== undefined) {
      tag = "s";
      body = m[5];
    }
    if (tag) {
      const node = document.createElement(tag);
      node.textContent = body;
      container.appendChild(node);
    }
    last = m.index + m[0].length;
  }
  if (last < text.length) {
    container.appendChild(document.createTextNode(text.slice(last)));
  }
}

function appendInline(container, text, links = null) {
  if (typeof text !== "string" || text.length === 0) return;
  const mapped = hasLinkMap(links);
  let last = 0;
  INLINE_TOKEN_RE.lastIndex = 0;
  let m;
  while ((m = INLINE_TOKEN_RE.exec(text)) !== null) {
    const raw = m[0];
    let replacement = null;

    if (m[1] !== undefined) {
      const codeEl = document.createElement("code");
      codeEl.className = "pb-inline-code";
      codeEl.textContent = m[1];
      replacement = codeEl;
    } else if (m[2] !== undefined && m[3] !== undefined) {
      const label = m[3].trim();
      if (label) {
        const href = resolveLinkTarget(m[2], links);
        if (href) replacement = createSafeLink(href, label);
        else if (mapped) replacement = document.createTextNode(label);
      }
    } else if (m[4] !== undefined && m[5] !== undefined) {
      const href = resolveSafeHref(m[4]);
      const label = m[5].trim();
      if (href && label) replacement = createSafeLink(href, label);
    } else if (m[6] !== undefined) {
      const href = resolveSafeHref(m[6]);
      if (href) replacement = createSafeLink(href, urlLabel(href));
    } else if (m[7] !== undefined && m[8] !== undefined) {
      const href = resolveSafeHref(m[8]);
      const label = m[7].trim();
      if (href && label) replacement = createSafeLink(href, label);
    } else if (m[9] !== undefined) {
      const href = resolveSafeHref(m[9]);
      if (href) replacement = createSafeLink(href, urlLabel(href));
    }

    if (!replacement) continue;
    if (m.index > last) {
      appendEmphasisText(container, text.slice(last, m.index));
    }
    container.appendChild(replacement);
    last = m.index + raw.length;
  }
  if (last < text.length) {
    appendEmphasisText(container, text.slice(last));
  }
}

function appendInlineMultiline(container, text, links = null) {
  const lines = String(text ?? "").replace(/\r/g, "").split("\n");
  for (let i = 0; i < lines.length; i += 1) {
    if (i > 0) container.appendChild(document.createElement("br"));
    appendInline(container, lines[i], links);
  }
}

function parsePipeCells(line) {
  return line
    .trim()
    .replace(/^\||\|$/g, "")
    .split("|")
    .map((c) => c.trim());
}

function renderCodeElement(source, language = "") {
  const clean = String(source ?? "").replace(/\n+$/, "");
  const lang = typeof language === "string" ? language.trim() : "";
  const lower = lang.toLowerCase();
  const isJson = lower === "json" || lower === "jsonc";

  const wrap = document.createElement("div");
  wrap.className = "pb-code-wrap";
  if (lang) {
    const head = document.createElement("div");
    head.className = "pb-code-head";
    const badge = document.createElement("span");
    badge.className = "pb-code-lang";
    badge.textContent = lang;
    head.appendChild(badge);
    wrap.appendChild(head);
  }

  const pre = document.createElement("pre");
  pre.className = "pb-code";
  const code = document.createElement("code");

  let last = 0;
  CODE_TOKEN_RE.lastIndex = 0;
  let m;
  while ((m = CODE_TOKEN_RE.exec(clean)) !== null) {
    if (m.index > last) {
      code.appendChild(document.createTextNode(clean.slice(last, m.index)));
    }
    const tok = m[0];
    let cls = null;
    if (tok.startsWith("//") || tok.startsWith("#") || tok.startsWith("--")) {
      cls = "pb-tok-com";
    } else if (tok[0] === '"' || tok[0] === "'" || tok[0] === "`") {
      cls = "pb-tok-str";
    } else if (/^\d/.test(tok)) {
      cls = "pb-tok-num";
    } else if (
      !isJson &&
      (KEYWORDS.has(tok) || (lower === "sql" && KEYWORDS.has(tok.toUpperCase())))
    ) {
      cls = "pb-tok-kw";
    } else if (!isJson && /^[A-Z][A-Za-z0-9_]*$/.test(tok)) {
      cls = "pb-tok-type";
    }
    if (cls) {
      const span = document.createElement("span");
      span.className = cls;
      span.textContent = tok;
      code.appendChild(span);
    } else {
      code.appendChild(document.createTextNode(tok));
    }
    last = m.index + tok.length;
  }
  if (last < clean.length) {
    code.appendChild(document.createTextNode(clean.slice(last)));
  }

  pre.appendChild(code);
  wrap.appendChild(pre);
  return wrap;
}

function buildTableElement(columns, rows, label = "Decision detail table", links = null) {
  const cols = Array.isArray(columns)
    ? columns.map((c) => (typeof c === "string" ? c : String(c ?? "")))
    : [];
  const normRows = [];
  if (Array.isArray(rows)) {
    for (const row of rows) {
      let cells = null;
      let tone = null;
      if (Array.isArray(row)) {
        cells = row;
      } else if (row && typeof row === "object" && Array.isArray(row.cells)) {
        cells = row.cells;
        tone = VALID_TONES.has(row.tone) ? row.tone : null;
      }
      if (!cells) continue;
      const mapped = cells.map((cell) => {
        if (cell && typeof cell === "object" && !Array.isArray(cell)) {
          return {
            text: typeof cell.text === "string" ? cell.text : String(cell.text ?? ""),
            tone: VALID_TONES.has(cell.tone) ? cell.tone : null,
          };
        }
        return { text: typeof cell === "string" ? cell : String(cell ?? ""), tone: null };
      });
      if (mapped.some((c) => c.text.trim().length > 0)) {
        normRows.push({ cells: mapped, tone });
      }
    }
  }
  if (normRows.length === 0) return null;

  const hasCols = cols.some((c) => c.trim().length > 0);
  const colCount = Math.max(cols.length, ...normRows.map((r) => r.cells.length), 0);
  if (colCount === 0) return null;

  const scroller = document.createElement("div");
  scroller.className = "evidence-table-wrap";
  scroller.tabIndex = 0;
  scroller.setAttribute("role", "region");
  scroller.setAttribute("aria-label", label);

  const tableEl = document.createElement("table");
  tableEl.className = "evidence-table";

  if (hasCols) {
    const thead = document.createElement("thead");
    const tr = document.createElement("tr");
    for (let i = 0; i < colCount; i += 1) {
      const th = document.createElement("th");
      th.scope = "col";
      appendInline(th, cols[i] || "", links);
      tr.appendChild(th);
    }
    thead.appendChild(tr);
    tableEl.appendChild(thead);
  }

  const tbody = document.createElement("tbody");
  for (const row of normRows) {
    const tr = document.createElement("tr");
    if (row.tone) tr.dataset.tone = row.tone;
    for (let i = 0; i < colCount; i += 1) {
      const cell = row.cells[i] || { text: "", tone: null };
      const td = document.createElement("td");
      if (cell.tone) td.dataset.tone = cell.tone;
      const colLabel = hasCols ? nonEmptyText(cols[i]) : "";
      if (colLabel) {
        const lbl = document.createElement("span");
        lbl.className = "evidence-cell-label";
        lbl.textContent = colLabel;
        td.appendChild(lbl);
      }
      const val = document.createElement("span");
      val.className = "evidence-cell-value";
      appendInline(val, cell.text, links);
      td.appendChild(val);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  tableEl.appendChild(tbody);
  scroller.appendChild(tableEl);
  return scroller;
}

function renderProse(text, links = null) {
  const wrap = document.createElement("div");
  wrap.className = "pb-prose";
  const lines = String(text ?? "").replace(/\r/g, "").split("\n");

  for (let i = 0; i < lines.length; ) {
    const line = lines[i];
    if (!line.trim()) {
      i += 1;
      continue;
    }

    const fence = line.match(/^\s*```([^\s]*)/);
    if (fence) {
      const codeLines = [];
      i += 1;
      while (i < lines.length && !/^\s*```/.test(lines[i])) {
        codeLines.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      wrap.appendChild(renderCodeElement(codeLines.join("\n"), fence[1] || ""));
      continue;
    }

    const heading = line.match(/^(#{1,4})\s+(.+)/);
    if (heading) {
      const level = Math.min(6, heading[1].length + 2);
      const h = document.createElement(`h${level}`);
      h.className = "pb-md-heading";
      appendInline(h, heading[2], links);
      wrap.appendChild(h);
      i += 1;
      continue;
    }

    if (/^\s*([-*_])(?:\s*\1){2,}\s*$/.test(line)) {
      const hr = document.createElement("hr");
      hr.className = "pb-hr";
      wrap.appendChild(hr);
      i += 1;
      continue;
    }

    if (line.includes("|") && /^\s*\|?\s*:?-{3}/.test(lines[i + 1] || "")) {
      const cols = parsePipeCells(line);
      const rows = [];
      i += 2;
      while (i < lines.length && lines[i].includes("|") && lines[i].trim()) {
        rows.push(parsePipeCells(lines[i]));
        i += 1;
      }
      const tbl = buildTableElement(cols, rows, undefined, links);
      if (tbl) wrap.appendChild(tbl);
      continue;
    }

    if (/^\s*(?:[-*+]\s|\d+\.\s)/.test(line)) {
      const ordered = /^\s*\d+\./.test(line);
      const list = document.createElement(ordered ? "ol" : "ul");
      list.className = "pb-list";
      while (
        i < lines.length &&
        (ordered ? /^\s*\d+\.\s/ : /^\s*[-*+]\s/).test(lines[i])
      ) {
        const cleaned = lines[i]
          .replace(/^\s*(?:[-*+]|\d+\.)\s+/, "")
          .replace(/^\[([ x])\]\s/i, (_, mark) =>
            mark.toLowerCase() === "x" ? "✓ " : "○ "
          );
        const li = document.createElement("li");
        appendInline(li, cleaned, links);
        list.appendChild(li);
        i += 1;
      }
      wrap.appendChild(list);
      continue;
    }

    if (/^\s*>\s?/.test(line)) {
      const quoteLines = [];
      while (i < lines.length && /^\s*>/.test(lines[i])) {
        quoteLines.push(lines[i].replace(/^\s*>\s?/, ""));
        i += 1;
      }
      const bq = document.createElement("blockquote");
      bq.className = "pb-quote";
      appendInlineMultiline(bq, quoteLines.join("\n"), links);
      wrap.appendChild(bq);
      continue;
    }

    const para = [line];
    i += 1;
    while (
      i < lines.length &&
      lines[i].trim() &&
      !/^(?:#{1,4}\s|\s*```|\s*>\s?|\s*[-*+]\s|\s*\d+\.\s)/.test(lines[i]) &&
      !(lines[i].includes("|") && /^\s*\|?\s*:?-{3}/.test(lines[i + 1] || ""))
    ) {
      para.push(lines[i]);
      i += 1;
    }
    const p = document.createElement("p");
    appendInlineMultiline(p, para.join("\n"), links);
    wrap.appendChild(p);
  }

  return wrap;
}

function svgEl(tag, attrs = {}) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v !== undefined && v !== null) el.setAttribute(k, String(v));
  }
  return el;
}

function normalizeChart(block) {
  if (Array.isArray(block.data)) {
    return {
      chartType:
        block.chartType === "line" || block.chartType === "area"
          ? block.chartType
          : "bar",
      data: block.data.map((d) => ({
        x: d && d.x != null ? d.x : "",
        y: Number(d && d.y) || 0,
        series: d && d.series != null ? String(d.series) : undefined,
      })),
      xLabel: typeof block.xLabel === "string" ? block.xLabel : undefined,
      yLabel: typeof block.yLabel === "string" ? block.yLabel : undefined,
    };
  }
  const spec = block.spec && typeof block.spec === "object" ? block.spec : {};
  const markRaw = spec.mark;
  const markStr =
    typeof markRaw === "string"
      ? markRaw
      : markRaw && typeof markRaw === "object"
        ? String(markRaw.type ?? "bar")
        : "bar";
  const chartType =
    markStr === "area" ? "area" : markStr === "line" ? "line" : "bar";
  const enc = spec.encoding && typeof spec.encoding === "object" ? spec.encoding : {};
  const xField = String((enc.x && enc.x.field) ?? "x");
  const yField = String((enc.y && enc.y.field) ?? "y");
  const colorField = enc.color && enc.color.field ? String(enc.color.field) : undefined;
  const rawValues =
    spec.data && Array.isArray(spec.data.values) ? spec.data.values : [];
  const data = rawValues.map((row) => ({
    x:
      row && typeof row[xField] === "number"
        ? row[xField]
        : String((row && row[xField]) ?? ""),
    y: Number(row && row[yField]) || 0,
    series: colorField ? String((row && row[colorField]) ?? "") : undefined,
  }));
  return {
    chartType,
    data,
    xLabel: enc.x && typeof enc.x.title === "string" ? enc.x.title : undefined,
    yLabel: enc.y && typeof enc.y.title === "string" ? enc.y.title : undefined,
  };
}

function renderChartSvgElement(block) {
  const { chartType, data, xLabel, yLabel } = normalizeChart(block);
  if (!data.length) {
    const empty = document.createElement("p");
    empty.className = "muted-state";
    empty.textContent = "No chart data.";
    return empty;
  }

  const seriesNames = Array.from(new Set(data.map((d) => d.series ?? "value")));
  const xCats = Array.from(new Set(data.map((d) => String(d.x))));
  const maxVal = Math.max(1, ...data.map((d) => Math.max(0, d.y)));
  const step = Math.pow(10, Math.floor(Math.log10(maxVal))) / 2;
  const niceMax = Math.ceil(maxVal / step) * step;

  const w = 560;
  const h = 240;
  const padL = 48;
  const padR = 18;
  const padT = seriesNames.length > 1 ? 30 : 16;
  const padB = xLabel ? 44 : 30;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;

  const svg = svgEl("svg", {
    class: "pb-svg-chart",
    viewBox: `0 0 ${w} ${h}`,
    role: "img",
    "aria-label": nonEmptyText(block.title) || nonEmptyText(block.caption) || "Chart",
  });

  if (seriesNames.length > 1) {
    seriesNames.forEach((ser, i) => {
      svg.appendChild(
        svgEl("rect", {
          x: padL + i * 110,
          y: 8,
          width: 10,
          height: 10,
          rx: 2,
          fill: PALETTE[i % PALETTE.length],
        })
      );
      const t = svgEl("text", {
        x: padL + i * 110 + 14,
        y: 17,
        "font-size": 10.5,
        fill: "var(--foreground)",
      });
      t.textContent = ser;
      svg.appendChild(t);
    });
  }

  for (let i = 0; i <= 4; i += 1) {
    const val = (niceMax * i) / 4;
    const y = padT + plotH - (val / niceMax) * plotH;
    svg.appendChild(
      svgEl("line", {
        x1: padL,
        y1: y,
        x2: w - padR,
        y2: y,
        stroke: "var(--border)",
        "stroke-opacity": 0.8,
      })
    );
    const t = svgEl("text", {
      x: padL - 8,
      y: y + 4,
      "text-anchor": "end",
      "font-size": 10,
      fill: "var(--muted-foreground)",
    });
    t.textContent = Number.isInteger(val) ? String(val) : val.toFixed(1);
    svg.appendChild(t);
  }

  svg.appendChild(
    svgEl("line", {
      x1: padL,
      y1: padT + plotH,
      x2: w - padR,
      y2: padT + plotH,
      stroke: "var(--border)",
    })
  );

  const labelStride = Math.max(1, Math.ceil(xCats.length / 8));

  if (chartType === "bar") {
    const slotW = plotW / xCats.length;
    const groupW = Math.min(slotW * 0.72, 64 * seriesNames.length);
    const barW = Math.max(6, groupW / seriesNames.length - 2);
    xCats.forEach((cat, ci) => {
      const cx = padL + ci * slotW + slotW / 2;
      if (ci % labelStride === 0) {
        const t = svgEl("text", {
          x: cx,
          y: h - (xLabel ? 22 : 10),
          "text-anchor": "middle",
          "font-size": 10,
          fill: "var(--muted-foreground)",
        });
        t.textContent = cat.length > 12 ? `${cat.slice(0, 11)}…` : cat;
        svg.appendChild(t);
      }
      seriesNames.forEach((ser, si) => {
        const datum = data.find(
          (d) => String(d.x) === cat && (d.series ?? "value") === ser
        );
        if (!datum) return;
        const bh = (Math.max(0, datum.y) / niceMax) * plotH;
        const bx = cx - groupW / 2 + si * (barW + 2);
        const by = padT + plotH - bh;
        const rect = svgEl("rect", {
          x: bx,
          y: by,
          width: barW,
          height: bh,
          rx: 3,
          fill: PALETTE[si % PALETTE.length],
        });
        const tip = svgEl("title");
        tip.textContent = `${cat}: ${datum.y}`;
        rect.appendChild(tip);
        svg.appendChild(rect);
      });
    });
  } else {
    const xPos = (ci) =>
      xCats.length === 1
        ? padL + plotW / 2
        : padL + (ci / (xCats.length - 1)) * plotW;
    xCats.forEach((cat, ci) => {
      if (ci % labelStride === 0 || ci === xCats.length - 1) {
        const t = svgEl("text", {
          x: xPos(ci),
          y: h - (xLabel ? 22 : 10),
          "text-anchor": "middle",
          "font-size": 10,
          fill: "var(--muted-foreground)",
        });
        t.textContent = cat.length > 12 ? `${cat.slice(0, 11)}…` : cat;
        svg.appendChild(t);
      }
    });
    seriesNames.forEach((ser, si) => {
      const color = PALETTE[si % PALETTE.length];
      const pts = xCats
        .map((cat, ci) => {
          const d = data.find(
            (row) => String(row.x) === cat && (row.series ?? "value") === ser
          );
          return d
            ? {
                x: xPos(ci),
                y: padT + plotH - (Math.max(0, d.y) / niceMax) * plotH,
                cat,
                val: d.y,
              }
            : null;
        })
        .filter(Boolean);
      if (!pts.length) return;
      const linePath = pts
        .map((p, i) => `${i === 0 ? "M" : "L"}${p.x},${p.y}`)
        .join(" ");
      if (chartType === "area") {
        const baseY = padT + plotH;
        const areaPath = `${linePath} L${pts[pts.length - 1].x},${baseY} L${pts[0].x},${baseY} Z`;
        svg.appendChild(
          svgEl("path", { d: areaPath, fill: color, "fill-opacity": 0.14 })
        );
      }
      svg.appendChild(
        svgEl("path", {
          d: linePath,
          fill: "none",
          stroke: color,
          "stroke-width": 2.2,
          "stroke-linejoin": "round",
          "stroke-linecap": "round",
        })
      );
      for (const p of pts) {
        const circle = svgEl("circle", { cx: p.x, cy: p.y, r: 3.2, fill: color });
        const tip = svgEl("title");
        tip.textContent = `${p.cat}: ${p.val}`;
        circle.appendChild(tip);
        svg.appendChild(circle);
      }
    });
  }

  if (xLabel) {
    const tx = svgEl("text", {
      x: padL + plotW / 2,
      y: h - 4,
      "text-anchor": "middle",
      "font-size": 10.5,
      fill: "var(--muted-foreground)",
    });
    tx.textContent = xLabel;
    svg.appendChild(tx);
  }
  if (yLabel) {
    const ty = svgEl("text", {
      x: 12,
      y: padT + plotH / 2,
      "text-anchor": "middle",
      "font-size": 10.5,
      fill: "var(--muted-foreground)",
      transform: `rotate(-90 12 ${padT + plotH / 2})`,
    });
    ty.textContent = yLabel;
    svg.appendChild(ty);
  }

  return svg;
}

function parseSimpleFlow(format, source) {
  const nodes = new Map();
  const edges = [];
  const addGraphNode = (target, id, label) => {
    if (typeof id !== "string") return;
    const cleanId = id.trim();
    if (!cleanId) return;
    const prev = target.get(cleanId);
    const cleanLabel = typeof label === "string" ? label.trim().replace(/^["']|["']$/g, "") : "";
    if (!prev) {
      target.set(cleanId, { id: cleanId, label: cleanLabel || cleanId });
    } else if (cleanLabel && prev.label === cleanId) {
      prev.label = cleanLabel;
    }
  };
  const addNode = (id, label) => addGraphNode(nodes, id, label);
  const groups = [];
  let activeGroup = null;
  let subgraphDepth = 0;
  let hasUngroupedEdge = false;
  const parseSubgraphTitle = (rest) => {
    const trimmed = rest.trim();
    const bracketed = trimmed.match(/^[A-Za-z0-9_.-]+\s*\[([^\]]+)\]$/);
    const raw = bracketed ? bracketed[1] : trimmed;
    return raw.trim().replace(/^["']|["']$/g, "");
  };
  const addEdge = (fromId, fromLabel, toId, toLabel, label, dashed) => {
    addNode(fromId, fromLabel);
    addNode(toId, toLabel);
    const edge = { from: fromId, to: toId, label, dashed };
    edges.push(edge);
    if (activeGroup) {
      addGraphNode(activeGroup.nodes, fromId, fromLabel);
      addGraphNode(activeGroup.nodes, toId, toLabel);
      activeGroup.edges.push(edge);
    } else {
      hasUngroupedEdge = true;
    }
  };

  const lines = String(source ?? "").replace(/\r/g, "").split("\n");
  if (format === "dot") {
    for (const rawLine of lines) {
      const line = rawLine.trim().replace(/;$/, "");
      if (!line || line.startsWith("//") || /^(?:di)?graph\b|\{|\}/i.test(line)) continue;
      const edgeM = line.match(
        /^([A-Za-z0-9_.-]+)\s*->\s*([A-Za-z0-9_.-]+)(?:\s*\[([^\]]*)\])?/
      );
      if (edgeM) {
        addNode(edgeM[1], "");
        addNode(edgeM[2], "");
        const attrs = edgeM[3] || "";
        const lblM = attrs.match(/label\s*=\s*"([^"]*)"/);
        edges.push({
          from: edgeM[1],
          to: edgeM[2],
          label: lblM ? lblM[1] : "",
          dashed: /style\s*=\s*"?dashed"?/i.test(attrs),
        });
        continue;
      }
      const nodeM = line.match(/^([A-Za-z0-9_.-]+)\s*\[([^\]]*)\]/);
      if (nodeM) {
        const lblM = nodeM[2].match(/label\s*=\s*"([^"]*)"/);
        addNode(nodeM[1], lblM ? lblM[1] : "");
      }
    }
  } else {
    const nodeTok =
      /([A-Za-z0-9_.-]+)(?:\[\(([^)]+)\)\]|\[([^\]]+)\]|\(([^)]+)\)|\{([^}]+)\})?/;
    const edgeRe = new RegExp(
      `^${nodeTok.source}\\s*(-->|-.->|---|-\\.\\s*([^.]+?)\\s*\\.->|-->\\|([^|]+)\\|)\\s*(?:\\|([^|]+)\\|\\s*)?${nodeTok.source}$`
    );
    for (const rawLine of lines) {
      const line = rawLine.trim();
      if (!line || line.startsWith("%%")) continue;
      const subM = line.match(/^subgraph\s+(.+)$/i);
      if (subM) {
        if (subgraphDepth === 0) {
          activeGroup = { title: parseSubgraphTitle(subM[1]), nodes: new Map(), edges: [] };
          groups.push(activeGroup);
        }
        subgraphDepth += 1;
        continue;
      }
      if (/^end$/i.test(line)) {
        if (subgraphDepth > 0) {
          subgraphDepth -= 1;
          if (subgraphDepth === 0) activeGroup = null;
        }
        continue;
      }
      if (/^(?:flowchart|graph|direction|style|classDef|class)\b/i.test(line)) {
        continue;
      }
      if (line.includes("~~~")) continue;
      const parts = line.split(/\s+(?=-->|-.->|-\.\s*[^.]+?\s*\.->)/);
      if (parts.length > 2) {
        let prevSpec = parts[0];
        for (let idx = 1; idx < parts.length; idx += 1) {
          const combined = `${prevSpec} ${parts[idx]}`;
          const m = combined.match(edgeRe);
          if (!m) break;
          const fromLabel = m[2] || m[3] || m[4] || m[5] || "";
          const toLabel = m[11] || m[12] || m[13] || m[14] || "";
          addEdge(m[1], fromLabel, m[10], toLabel, (m[7] || m[8] || m[9] || "").trim(), m[6].startsWith("-."));
          prevSpec = m[10];
        }
        continue;
      }
      const m = line.match(edgeRe);
      if (m) {
        const fromLabel = m[2] || m[3] || m[4] || m[5] || "";
        const toLabel = m[11] || m[12] || m[13] || m[14] || "";
        addEdge(m[1], fromLabel, m[10], toLabel, (m[7] || m[8] || m[9] || "").trim(), m[6].startsWith("-."));
      }
    }
  }

  if (nodes.size === 0 || edges.length === 0) return null;
  const validGroups =
    !hasUngroupedEdge &&
    groups.length >= 2 &&
    groups.every((g) => g.title && g.nodes.size > 0 && g.edges.length > 0)
      ? groups.map((g) => ({ title: g.title, nodes: Array.from(g.nodes.values()), edges: g.edges }))
      : null;
  return validGroups
    ? { nodes: Array.from(nodes.values()), edges, groups: validGroups }
    : { nodes: Array.from(nodes.values()), edges };
}

function renderDirectedGraphSvg(nodes, edges, ariaLabel) {
  const idToNode = new Map(nodes.map((n) => [n.id, n]));
  const inDeg = new Map(nodes.map((n) => [n.id, 0]));
  const adj = new Map(nodes.map((n) => [n.id, []]));
  for (const e of edges) {
    if (!idToNode.has(e.from) || !idToNode.has(e.to)) continue;
    adj.get(e.from).push(e.to);
    inDeg.set(e.to, (inDeg.get(e.to) || 0) + 1);
  }

  // Assign columns via BFS topological layering
  const layer = new Map();
  const queue = [];
  for (const n of nodes) {
    if ((inDeg.get(n.id) || 0) === 0) {
      layer.set(n.id, 0);
      queue.push(n.id);
    }
  }
  if (queue.length === 0 && nodes.length > 0) {
    layer.set(nodes[0].id, 0);
    queue.push(nodes[0].id);
  }
  while (queue.length > 0) {
    const cur = queue.shift();
    const curLayer = layer.get(cur) || 0;
    for (const nxt of adj.get(cur) || []) {
      const nextLayer = curLayer + 1;
      if (!layer.has(nxt) || (layer.get(nxt) < nextLayer && nextLayer < nodes.length)) {
        layer.set(nxt, nextLayer);
        queue.push(nxt);
      }
    }
  }
  for (const n of nodes) {
    if (!layer.has(n.id)) layer.set(n.id, 0);
  }

  const columns = new Map();
  for (const n of nodes) {
    const col = layer.get(n.id) || 0;
    if (!columns.has(col)) columns.set(col, []);
    columns.get(col).push(n);
  }

  const colKeys = Array.from(columns.keys()).sort((a, b) => a - b);
  const nodeW = 148;
  const nodeH = 54;
  const gapX = 84;
  const gapY = 26;
  const pad = 18;
  const maxRows = Math.max(1, ...colKeys.map((k) => columns.get(k).length));
  const width = pad * 2 + colKeys.length * nodeW + Math.max(0, colKeys.length - 1) * gapX;
  const height = pad * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * gapY;

  const pos = new Map();
  colKeys.forEach((colKey, ci) => {
    const list = columns.get(colKey);
    const totalH = list.length * nodeH + Math.max(0, list.length - 1) * gapY;
    const startY = (height - totalH) / 2;
    list.forEach((n, ri) => {
      pos.set(n.id, {
        x: pad + ci * (nodeW + gapX),
        y: startY + ri * (nodeH + gapY),
      });
    });
  });

  const markerId = `pb-arrow-${++frameSeq}`;
  const svg = svgEl("svg", {
    class: "pb-svg-diagram",
    width,
    height,
    viewBox: `0 0 ${width} ${height}`,
    role: "img",
    "aria-label": ariaLabel,
  });

  const defs = svgEl("defs");
  const marker = svgEl("marker", {
    id: markerId,
    viewBox: "0 0 10 10",
    refX: 8,
    refY: 5,
    markerWidth: 6,
    markerHeight: 6,
    orient: "auto-start-reverse",
  });
  marker.appendChild(svgEl("path", { d: "M 0 1 L 10 5 L 0 9 z", fill: "var(--muted-foreground)" }));
  defs.appendChild(marker);
  svg.appendChild(defs);

  const edgeEls = [];
  for (const e of edges) {
    const a = pos.get(e.from);
    const b = pos.get(e.to);
    if (!a || !b) continue;
    const g = svgEl("g", {
      class: "pb-graph-edge",
      "data-from": e.from,
      "data-to": e.to,
    });
    const sameNode = e.from === e.to;
    let d;
    let lx;
    let ly;
    if (sameNode) {
      d = `M ${a.x + nodeW / 2} ${a.y} C ${a.x + nodeW / 2 - 22} ${a.y - 26}, ${a.x + nodeW / 2 + 22} ${a.y - 26}, ${a.x + nodeW / 2 + 6} ${a.y}`;
      lx = a.x + nodeW / 2;
      ly = a.y - 18;
    } else {
      const forward = b.x >= a.x;
      const x1 = forward ? a.x + nodeW : a.x;
      const y1 = a.y + nodeH / 2;
      const x2 = forward ? b.x : b.x + nodeW;
      const y2 = b.y + nodeH / 2;
      const mx = (x1 + x2) / 2;
      d = `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`;
      lx = mx;
      ly = (y1 + y2) / 2 - 6;
    }
    const pathAttrs = {
      d,
      fill: "none",
      stroke: "var(--muted-foreground)",
      "stroke-width": 1.6,
      "marker-end": `url(#${markerId})`,
    };
    if (e.dashed) pathAttrs["stroke-dasharray"] = "5 4";
    g.appendChild(svgEl("path", pathAttrs));
    if (e.label) {
      const text = e.label.length > 26 ? `${e.label.slice(0, 25)}…` : e.label;
      const pillW = Math.max(32, text.length * 6.4 + 12);
      g.appendChild(
        svgEl("rect", {
          x: lx - pillW / 2,
          y: ly - 10,
          width: pillW,
          height: 15,
          rx: 4,
          fill: "var(--card)",
        })
      );
      const lbl = svgEl("text", {
        x: lx,
        y: ly + 1,
        "text-anchor": "middle",
        "font-size": 10.5,
        fill: "var(--muted-foreground)",
      });
      lbl.textContent = text;
      g.appendChild(lbl);
    }
    svg.appendChild(g);
    edgeEls.push(g);
  }

  const nodeEls = new Map();
  for (const n of nodes) {
    const p = pos.get(n.id);
    if (!p) continue;
    const g = svgEl("g", { class: "pb-graph-node", "data-node-id": n.id });
    g.appendChild(
      svgEl("rect", {
        x: p.x,
        y: p.y,
        width: nodeW,
        height: nodeH,
        rx: 10,
        fill: "var(--card)",
        stroke: "var(--border)",
        "stroke-width": 1.5,
      })
    );
    const title = svgEl("text", {
      x: p.x + nodeW / 2,
      y: p.y + (n.sub ? 22 : 31),
      "text-anchor": "middle",
      "font-size": 12.5,
      "font-weight": 600,
      fill: "var(--foreground)",
    });
    const nameStr = String(n.label || n.id);
    title.textContent = nameStr.length > 20 ? `${nameStr.slice(0, 19)}…` : nameStr;
    g.appendChild(title);
    if (n.sub) {
      const sub = svgEl("text", {
        x: p.x + nodeW / 2,
        y: p.y + 39,
        "text-anchor": "middle",
        "font-size": 10,
        fill: "var(--muted-foreground)",
      });
      sub.textContent = n.sub.length > 24 ? `${n.sub.slice(0, 23)}…` : n.sub;
      g.appendChild(sub);
    }
    svg.appendChild(g);
    nodeEls.set(n.id, g);
  }

  return { svg, nodeEls, edgeEls };
}

function createDiagramStage(svg) {
  const stage = document.createElement("div");
  stage.className = "pb-diagram-stage";
  stage.tabIndex = 0;
  stage.appendChild(svg);
  return stage;
}

function renderArchBlock(archDoc, fallbackTitle = "Architecture diagram", links = null) {
  const wrap = document.createElement("div");
  wrap.className = "pb-arch";

  const heading = nonEmptyText(archDoc.title) || nonEmptyText(archDoc.name);
  if (heading) {
    const h = document.createElement("p");
    h.className = "pb-arch-title";
    h.textContent = heading;
    wrap.appendChild(h);
  }

  const rawNodes = Array.isArray(archDoc.nodes) ? archDoc.nodes : [];
  const rawEdges = Array.isArray(archDoc.edges) ? archDoc.edges : [];
  const nodes = rawNodes
    .filter((n) => n && typeof n.id === "string")
    .map((n) => ({
      id: n.id,
      label: nonEmptyText(n.name) || n.id,
      sub: nonEmptyText(n.medium) || nonEmptyText(n.role) || nonEmptyText(n.kind),
      status: nonEmptyText(n.status),
      badges: Array.isArray(n.badges) ? n.badges : [],
    }));
  const edges = rawEdges
    .filter((e) => e && typeof e.from === "string" && typeof e.to === "string")
    .map((e) => ({
      from: e.from,
      to: e.to,
      label: nonEmptyText(e.label),
      dashed: e.kind === "copy" || e.kind === "async",
    }));

  const graph = nodes.length > 0
    ? renderDirectedGraphSvg(nodes, edges, heading || fallbackTitle)
    : null;

  const stories = Array.isArray(archDoc.stories)
    ? archDoc.stories.filter((s) => s && typeof s.label === "string" && Array.isArray(s.steps))
    : [];

  if (stories.length > 0 && graph) {
    const storyBar = document.createElement("div");
    storyBar.className = "pb-arch-stories";
    storyBar.setAttribute("role", "tablist");
    storyBar.setAttribute("aria-label", "Architecture walkthroughs");

    const stepsList = document.createElement("ol");
    stepsList.className = "pb-arch-steps";

    const selectStory = (idx) => {
      const buttons = storyBar.querySelectorAll("button");
      buttons.forEach((b, i) => {
        b.setAttribute("aria-selected", i === idx ? "true" : "false");
        b.classList.toggle("is-active", i === idx);
      });
      const story = stories[idx];
      const activeNodes = new Set();
      const activeEdges = new Set();
      stepsList.replaceChildren();
      for (const step of story.steps) {
        if (step && typeof step.from === "string") activeNodes.add(step.from);
        if (step && typeof step.to === "string") activeNodes.add(step.to);
        if (step && typeof step.from === "string" && typeof step.to === "string") {
          activeEdges.add(`${step.from}->${step.to}`);
        }
        const li = document.createElement("li");
        li.className = "pb-arch-step";
        if (step && step.mark === "risk") li.dataset.tone = "bad";
        appendInline(li, (step && step.say) || "", links);
        stepsList.appendChild(li);
      }
      for (const [id, g] of graph.nodeEls) {
        g.classList.toggle("is-active", activeNodes.has(id));
      }
      for (const g of graph.edgeEls) {
        const key = `${g.getAttribute("data-from")}->${g.getAttribute("data-to")}`;
        g.classList.toggle("is-active", activeEdges.has(key));
      }
    };

    stories.forEach((story, idx) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.role = "tab";
      btn.className = "pb-tab-btn";
      btn.textContent = story.label;
      btn.addEventListener("click", () => selectStory(idx));
      storyBar.appendChild(btn);
    });

    wrap.appendChild(storyBar);
    wrap.appendChild(createDiagramStage(graph.svg));
    wrap.appendChild(stepsList);
    selectStory(0);
  } else if (graph) {
    wrap.appendChild(createDiagramStage(graph.svg));
  }

  const notes = Array.isArray(archDoc.notes)
    ? archDoc.notes.filter((n) => n && nonEmptyText(n.text))
    : [];
  if (notes.length > 0) {
    const ul = document.createElement("ul");
    ul.className = "pb-list pb-arch-notes";
    for (const note of notes) {
      const li = document.createElement("li");
      appendInline(li, note.text, links);
      ul.appendChild(li);
    }
    wrap.appendChild(ul);
  }

  return wrap;
}

function renderCompareElement(options, links = null) {
  if (!Array.isArray(options) || options.length === 0) return null;
  const grid = document.createElement("div");
  grid.className = "pb-compare-grid";

  for (const opt of options) {
    if (!opt || typeof opt !== "object") continue;
    const card = document.createElement("article");
    card.className = "pb-compare-card";
    if (opt.recommended) card.dataset.recommended = "true";

    const header = document.createElement("header");
    header.className = "pb-compare-header";
    const strong = document.createElement("strong");
    strong.textContent = nonEmptyText(opt.title) || nonEmptyText(opt.name) || "Option";
    header.appendChild(strong);
    if (opt.recommended) {
      const badge = document.createElement("span");
      badge.className = "badge badge-recommended";
      badge.textContent = "Recommended";
      header.appendChild(badge);
    }
    card.appendChild(header);

    const consequence = nonEmptyText(opt.consequence);
    if (consequence) {
      const p = document.createElement("p");
      p.className = "pb-compare-text";
      appendInline(p, consequence, links);
      card.appendChild(p);
    }

    if (typeof opt.code === "string" && opt.code.trim()) {
      card.appendChild(renderCodeElement(opt.code, opt.language || ""));
    }

    if (Array.isArray(opt.points) && opt.points.length > 0) {
      const ul = document.createElement("ul");
      ul.className = "pb-compare-pts";
      for (const pt of opt.points) {
        if (typeof pt !== "string" || !pt.trim()) continue;
        const li = document.createElement("li");
        const m = pt.match(/^([+-])\s+/);
        if (m) {
          li.className = m[1] === "+" ? "pb-pt-plus" : "pb-pt-minus";
          appendInline(li, pt.slice(m[0].length), links);
        } else {
          appendInline(li, pt, links);
        }
        ul.appendChild(li);
      }
      card.appendChild(ul);
    }

    grid.appendChild(card);
  }

  return grid.childNodes.length > 0 ? grid : null;
}

function renderImageFigure(image, links = null) {
  const src = resolveSafeImageSrc(image && image.src);
  if (!src) {
    const p = document.createElement("p");
    p.className = "muted-state";
    p.textContent = "Unsupported image source.";
    return p;
  }
  const fig = document.createElement("figure");
  fig.className = "pb-visual";
  const img = document.createElement("img");
  img.className = "pb-image";
  img.src = src;
  img.alt = typeof image.alt === "string" ? image.alt : "";
  img.loading = "lazy";
  img.decoding = "async";
  fig.appendChild(img);
  if (nonEmptyText(image.caption)) {
    const cap = document.createElement("figcaption");
    cap.className = "pb-caption";
    appendInline(cap, image.caption, links);
    fig.appendChild(cap);
  }
  return fig;
}

function wrapVisualFigure(child, caption, visualKind, links = null) {
  const fig = document.createElement("figure");
  fig.className = "pb-visual";
  if (visualKind) fig.dataset.visual = visualKind;
  fig.appendChild(child);
  if (nonEmptyText(caption)) {
    const cap = document.createElement("figcaption");
    cap.className = "pb-caption";
    appendInline(cap, caption, links);
    fig.appendChild(cap);
  }
  return fig;
}

function normalizeVisualBlock(block) {
  const visual = nonEmptyText(block.visual);
  const source = typeof block.source === "string" ? block.source : "";
  const caption = block.caption;
  if (visual === "chart") {
    try {
      const parsed = JSON.parse(source);
      if (parsed && typeof parsed === "object") {
        if (Array.isArray(parsed.data)) {
          return { ...parsed, kind: "chart", caption: caption ?? parsed.caption };
        }
        return { kind: "chart", spec: parsed, caption };
      }
    } catch (_) {
      return { kind: "code", language: "json", source, caption };
    }
  }
  if (visual === "compare") {
    try {
      const parsed = JSON.parse(source);
      if (parsed && Array.isArray(parsed.options)) {
        return { kind: "compare", options: parsed.options, caption };
      }
    } catch (_) {
      return { kind: "code", language: "json", source, caption };
    }
  }
  if (visual === "arch") {
    try {
      const parsed = JSON.parse(source);
      if (parsed && typeof parsed === "object") {
        return { kind: "diagram", arch: parsed, caption };
      }
    } catch (_) {
      return { kind: "code", language: "json", source, caption };
    }
  }
  if (visual === "code" || visual.startsWith("code:")) {
    return { kind: "code", language: visual.startsWith("code:") ? visual.slice(5) : "", source, caption };
  }
  if (visual === "mermaid" || visual === "dot") {
    return { kind: "diagram", format: visual, source, caption };
  }
  return { kind: "code", language: visual, source, caption };
}

function safeScriptText(src) {
  return String(src ?? "").replace(/<\/script/gi, "<\\/script");
}

function safeStyleText(src) {
  return String(src ?? "").replace(/<\/style/gi, "<\\/style");
}

// Sandboxed custom runtime aligned with yasyf/cc-ui src/lib/custom.ts,
// stripped of privileged host bridges (no answer/answers/ask/open/model).
function buildKitScript(frameId) {
  return `
(() => {
  const FRAME_ID = ${JSON.stringify(frameId)};
  const drawers = new Set();
  let lastPayload = null;
  let drawing = Promise.resolve();
  window.pageErrors = [];

  const reportError = (msg) => {
    window.pageErrors.push(String(msg));
    window.parent.postMessage({ type: "cc-ui:error", id: FRAME_ID, message: String(msg) }, "*");
  };
  const origError = console.error.bind(console);
  console.error = (...args) => { reportError(args.map(String).join(" ")); origError(...args); };
  addEventListener("error", (e) => reportError(e.message || String(e.error)));
  addEventListener("unhandledrejection", (e) => reportError(String(e.reason)));

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  const time = (at) => {
    const ms = typeof at === "number" ? (at < 1e12 ? at * 1000 : at) : Date.parse(String(at));
    return Number.isNaN(ms) ? "" : new Date(ms).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" });
  };
  const ring = (done, total, label = "") => {
    const c = 2 * Math.PI * 26;
    const fill = total ? (done / total) * c : 0;
    return '<figure class="kit-ring" data-kit-component="progress" role="img" aria-label="' + esc(done + " of " + total + " " + label) + '"><svg viewBox="0 0 64 64"><circle r="26" cx="32" cy="32"/><circle class="done" r="26" cx="32" cy="32" stroke-dasharray="' + fill + " " + c + '"/></svg><figcaption><b>' + done + "</b>/" + total + " " + esc(label) + "</figcaption></figure>";
  };
  const counter = (el, to) => {
    el.dataset.kitCount = String(to);
    el.textContent = String(to);
  };
  const prose = (text) => String(text ?? "").split(/\\n\\s*\\n/).filter((p) => p.trim()).map((p) => "<p>" + esc(p).replace(/\\*\\*([^*]+)\\*\\*/g, "<strong>$1</strong>").replace(/\`([^\`]+)\`/g, "<code>$1</code>").replace(/\\n/g, "<br>") + "</p>").join("");

  const patch = (host, html) => {
    const tpl = document.createElement("template");
    tpl.innerHTML = html;
    const rec = (oldNode, nextNode) => {
      const keys = new Map(Array.from(oldNode.children).filter((n) => n.dataset && n.dataset.key).map((n) => [n.dataset.key, n]));
      let cur = oldNode.firstChild;
      for (const next of Array.from(nextNode.childNodes)) {
        const k = next.nodeType === 1 && next.dataset ? next.dataset.key : null;
        const kept = k ? keys.get(k) : (cur && cur.nodeType === next.nodeType && cur.nodeName === next.nodeName && !(cur.dataset && cur.dataset.key) ? cur : null);
        if (!kept) { oldNode.insertBefore(next, cur); continue; }
        if (kept !== cur) oldNode.insertBefore(kept, cur);
        if (kept.nodeType === 3) { if (kept.textContent !== next.textContent) kept.textContent = next.textContent; }
        else {
          for (const a of Array.from(kept.attributes)) if (!next.hasAttribute(a.name) && !(a.name === "open" && kept.tagName === "DETAILS")) kept.removeAttribute(a.name);
          for (const a of Array.from(next.attributes)) if (kept.getAttribute(a.name) !== a.value && !(a.name === "open" && kept.tagName === "DETAILS")) kept.setAttribute(a.name, a.value);
          if (!["INPUT", "TEXTAREA"].includes(kept.tagName)) rec(kept, next);
        }
        cur = kept.nextSibling;
      }
      while (cur) { const n = cur.nextSibling; cur.remove(); cur = n; }
    };
    rec(host, tpl.content);
  };

  const measureHeight = () => {
    const body = document.body;
    const docEl = document.documentElement;
    return Math.ceil(Math.max(
      body ? body.scrollHeight : 0,
      docEl ? docEl.getBoundingClientRect().height : 0
    ));
  };

  const reportHeight = () => {
    window.parent.postMessage({ type: "cc-ui:height", id: FRAME_ID, height: measureHeight() }, "*");
  };

  const setState = (state, error) => {
    document.documentElement.dataset.kitState = state;
    if (error) document.documentElement.dataset.kitError = error;
    const overflow = document.documentElement.scrollWidth > window.innerWidth + 1;
    window.parent.postMessage({ type: "cc-ui:state", id: FRAME_ID, state, error, overflow, height: measureHeight() }, "*");
  };

  const runDrawers = (payload) => {
    drawing = drawing.then(async () => {
      document.documentElement.dataset.kitState = "drawing";
      for (const draw of drawers) await draw(payload.rows, payload);
      setState("ready");
    }).catch((err) => {
      const msg = err && err.message ? err.message : String(err);
      reportError(msg);
      setState("failed", msg);
    });
  };

  const live = (draw) => {
    drawers.add(draw);
    if (lastPayload) runDrawers(lastPayload);
    return () => drawers.delete(draw);
  };

  window.kit = Object.freeze({ live, patch, prose, ring, counter, esc, time });

  window.addEventListener("message", (e) => {
    if (e.source !== window.parent || !e.data || typeof e.data !== "object") return;
    if (e.data.type === "cc-ui:rows") {
      lastPayload = e.data;
      runDrawers(e.data);
    }
  });

  const CTRL_SEL = "button,input,select,textarea,[role='button'],[role='tab'],[role='radio'],[role='checkbox']";
  const isControl = (n) => Boolean(n && n.nodeType === 1 && n.matches(CTRL_SEL));
  let interactTrigger = null;
  let revealTimer = 0;
  let revealRaf = 0;
  const changedNodes = new Set();

  const collectMutation = (m) => {
    if (!revealTimer) return;
    if (m.type === "characterData") {
      const p = m.target && m.target.parentElement;
      if (p && (!interactTrigger || !interactTrigger.contains(p))) changedNodes.add(p);
      return;
    }
    if (m.type === "childList") {
      let added = false;
      for (const n of m.addedNodes) {
        if (n.nodeType === 1) {
          if (!interactTrigger || !interactTrigger.contains(n)) { changedNodes.add(n); added = true; }
        } else if (n.nodeType === 3 && n.textContent && n.textContent.trim() && m.target && m.target.nodeType === 1) {
          if (!interactTrigger || !interactTrigger.contains(m.target)) { changedNodes.add(m.target); added = true; }
        }
      }
      if (!added && m.removedNodes.length && m.target && m.target.nodeType === 1 && !isControl(m.target)) {
        changedNodes.add(m.target);
      }
      return;
    }
    if (m.type === "attributes" && m.target && m.target.nodeType === 1 && m.target !== document.documentElement && m.target !== document.body && !isControl(m.target)) {
      changedNodes.add(m.target);
    }
  };

  const flushReveal = () => {
    revealRaf = 0;
    if (revealObs) for (const m of revealObs.takeRecords()) collectMutation(m);
    const list = Array.from(changedNodes).filter((n) => n && n.isConnected);
    const nonCtrl = list.filter((n) => !isControl(n));
    const targets = nonCtrl.length ? nonCtrl : list;
    const sy = window.scrollY || 0;
    let top = Infinity, bottom = -Infinity;
    for (const n of targets) {
      const r = n.getBoundingClientRect();
      if (r.width > 0 && r.height > 0) {
        if (r.top + sy < top) top = r.top + sy;
        if (r.bottom + sy > bottom) bottom = r.bottom + sy;
      }
    }
    if (bottom > top) {
      window.parent.postMessage({
        type: "cc-ui:reveal",
        id: FRAME_ID,
        top: Math.floor(top),
        bottom: Math.ceil(bottom),
        height: measureHeight(),
      }, "*");
      changedNodes.clear();
    }
  };

  const revealObs = typeof MutationObserver !== "undefined" ? new MutationObserver((list) => {
    for (const m of list) collectMutation(m);
    if (revealTimer && changedNodes.size && !revealRaf) revealRaf = requestAnimationFrame(flushReveal);
  }) : null;

  const onInteract = (e) => {
    const t = e.target && e.target.nodeType === 1 ? e.target : null;
    interactTrigger = t ? (t.closest(CTRL_SEL) || t) : null;
    changedNodes.clear();
    if (revealObs && document.body) {
      revealObs.observe(document.body, { subtree: true, childList: true, characterData: true, attributes: true });
    }
    if (revealTimer) clearTimeout(revealTimer);
    revealTimer = setTimeout(() => {
      revealTimer = 0;
      interactTrigger = null;
      if (revealObs) revealObs.disconnect();
    }, 250);
    if (!revealRaf) revealRaf = requestAnimationFrame(flushReveal);
  };

  for (const ev of ["click", "change", "input"]) {
    document.addEventListener(ev, onInteract, true);
  }
  if (typeof ResizeObserver !== "undefined") {
    const ro = new ResizeObserver(reportHeight);
    ro.observe(document.documentElement);
    if (document.body) ro.observe(document.body);
  }
  addEventListener("load", () => {
    window.parent.postMessage({ type: "cc-ui:ready", id: FRAME_ID }, "*");
    if (!drawers.size) setState("ready");
  });
})();
`.trim();
}

export function buildCustomSrcdoc(frameId, block) {
  const css = `${KIT_CSS}\n${safeStyleText(block.css || "")}`;
  const html =
    typeof block.html === "string"
      ? block.html
      : '<div id="app" data-kit-component="custom"></div>';
  const code =
    typeof block.code === "string" && block.code.length > 0
      ? `<script>${safeScriptText(block.code)}</script>`
      : "";
  return (
    `<!doctype html><html><head>` +
    `<meta http-equiv="Content-Security-Policy" content="${CUSTOM_CSP}">` +
    `<meta charset="utf-8">` +
    `<meta name="viewport" content="width=device-width,initial-scale=1">` +
    `<style>${css}</style>` +
    `</head><body>` +
    `<script>${safeScriptText(buildKitScript(frameId))}</script>` +
    `${html}${code}` +
    `</body></html>`
  );
}

function pruneFrames() {
  for (const [id, entry] of activeFrames) {
    if (!entry.iframe.isConnected) {
      activeFrames.delete(id);
    }
  }
}

function clampFrameHeight(value, minHeight) {
  const minH = Math.max(MIN_FRAME_HEIGHT, Math.min(MAX_FRAME_HEIGHT, minHeight));
  return Math.max(minH, Math.min(MAX_FRAME_HEIGHT, Math.ceil(value)));
}

function ensureMessageListener() {
  if (messageListenerBound || typeof window === "undefined") return;
  messageListenerBound = true;
  window.addEventListener("message", (event) => {
    if (!event.data || typeof event.data !== "object") return;
    const msg = event.data;
    const frameId = typeof msg.id === "string" ? msg.id : "";
    if (!frameId) return;
    const entry = activeFrames.get(frameId);
    if (!entry || !entry.iframe.isConnected || event.source !== entry.iframe.contentWindow) {
      return;
    }

    // Only layout/lifecycle messages are honored; privileged actions are dropped.
    switch (msg.type) {
      case "cc-ui:ready":
        entry.iframe.contentWindow.postMessage(
          { type: "cc-ui:rows", scope: "isolated", rows: {}, now: Date.now() },
          "*"
        );
        break;
      case "cc-ui:height":
        if (typeof msg.height === "number" && Number.isFinite(msg.height) && msg.height > 0) {
          entry.iframe.style.height = `${clampFrameHeight(msg.height, entry.minHeight)}px`;
        }
        break;
      case "cc-ui:reveal": {
        if (typeof msg.height === "number" && Number.isFinite(msg.height) && msg.height > 0) {
          entry.iframe.style.height = `${clampFrameHeight(msg.height, entry.minHeight)}px`;
        }
        if (
          typeof msg.top === "number" &&
          typeof msg.bottom === "number" &&
          Number.isFinite(msg.top) &&
          Number.isFinite(msg.bottom) &&
          msg.bottom > msg.top
        ) {
          const rect = entry.iframe.getBoundingClientRect();
          const vh = window.innerHeight || document.documentElement.clientHeight || 0;
          if (vh > 0) {
            const pad = 16;
            const resTop = rect.top + Math.max(0, Math.min(rect.height, msg.top));
            const resBottom = rect.top + Math.max(0, Math.min(rect.height, msg.bottom));
            if (resBottom > vh - pad) {
              const delta = Math.min(
                Math.ceil(resBottom - (vh - pad)),
                Math.max(0, Math.floor(resTop - pad))
              );
              if (delta > 0) window.scrollBy({ top: delta, behavior: "auto" });
            } else if (resTop < pad) {
              const delta = Math.floor(resTop - pad);
              if (delta < 0) window.scrollBy({ top: delta, behavior: "auto" });
            }
          }
        }
        break;
      }
      case "cc-ui:state":
        if (typeof msg.state === "string") entry.iframe.dataset.kitState = msg.state;
        if (typeof msg.error === "string" && msg.error) {
          entry.iframe.dataset.kitError = msg.error;
        }
        if (typeof msg.overflow === "boolean") {
          entry.iframe.dataset.kitOverflow = String(msg.overflow);
        }
        if (typeof msg.height === "number" && Number.isFinite(msg.height) && msg.height > 0) {
          entry.iframe.style.height = `${clampFrameHeight(msg.height, entry.minHeight)}px`;
        }
        break;
      case "cc-ui:error":
        if (typeof msg.message === "string" && msg.message) {
          entry.iframe.dataset.kitError = entry.iframe.dataset.kitError
            ? `${entry.iframe.dataset.kitError}; ${msg.message}`
            : msg.message;
        }
        break;
      default:
        break;
    }
  });
}

function renderCustomBlock(block) {
  pruneFrames();
  ensureMessageListener();

  const frameId = `pb-frame-${++frameSeq}`;
  const rawHeight = Number(block.height);
  const minHeight =
    Number.isFinite(rawHeight) && rawHeight > 0
      ? Math.max(MIN_FRAME_HEIGHT, Math.min(MAX_FRAME_HEIGHT, Math.ceil(rawHeight)))
      : MIN_FRAME_HEIGHT;
  const initialHeight =
    Number.isFinite(rawHeight) && rawHeight > 0 ? minHeight : DEFAULT_FRAME_HEIGHT;

  const host = document.createElement("div");
  host.className = "pb-custom-host";
  host.dataset.ccCustomKey = frameId;

  const iframe = document.createElement("iframe");
  iframe.className = "pb-custom-frame";
  iframe.setAttribute("sandbox", "allow-scripts");
  iframe.setAttribute("referrerpolicy", "no-referrer");
  iframe.setAttribute("title", nonEmptyText(block.title) || "Custom interactive view");
  iframe.dataset.ccFrame = frameId;
  iframe.dataset.kitState = "loading";
  iframe.style.height = `${initialHeight}px`;
  iframe.srcdoc = buildCustomSrcdoc(frameId, block);

  activeFrames.set(frameId, { iframe, minHeight });
  host.appendChild(iframe);
  return host;
}

function renderStoryBlock(block, links = null) {
  if (Array.isArray(block.beats) && block.beats.length > 0) {
    const beats = block.beats.filter(
      (b) => b && typeof b.label === "string" && typeof b.text === "string"
    );
    if (beats.length === 0) return null;

    const stepper = document.createElement("div");
    stepper.className = "pb-story-stepper";

    const nav = document.createElement("nav");
    nav.className = "pb-step-nav";
    nav.setAttribute("aria-label", "Story steps");

    const body = document.createElement("div");
    body.className = "pb-step-body";

    const foot = document.createElement("div");
    foot.className = "pb-step-foot";

    let activeIdx = 0;
    const update = (nextIdx) => {
      activeIdx = Math.min(Math.max(0, nextIdx), beats.length - 1);
      nav.replaceChildren();
      beats.forEach((b, i) => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = `pb-step-btn${i === activeIdx ? " is-active" : ""}`;
        btn.setAttribute("aria-current", i === activeIdx ? "step" : "false");
        const num = document.createElement("span");
        num.className = "pb-step-n";
        num.textContent = String(i + 1);
        const lbl = document.createElement("span");
        lbl.textContent = b.label;
        btn.append(num, lbl);
        btn.addEventListener("click", () => update(i));
        nav.appendChild(btn);
      });

      body.replaceChildren(renderProse(beats[activeIdx].text, links));
      foot.replaceChildren();

      const back = document.createElement("button");
      back.type = "button";
      back.className = "btn btn-outline btn-sm";
      back.textContent = "Back";
      back.disabled = activeIdx === 0;
      back.addEventListener("click", () => update(activeIdx - 1));
      foot.appendChild(back);

      if (activeIdx < beats.length - 1) {
        const next = document.createElement("button");
        next.type = "button";
        next.className = "btn btn-outline btn-sm";
        next.textContent = `Next: ${beats[activeIdx + 1].label}`;
        next.addEventListener("click", () => update(activeIdx + 1));
        foot.appendChild(next);
      }
    };

    stepper.append(nav, body, foot);
    update(0);
    return stepper;
  }

  const happened = nonEmptyText(block.happened);
  const matters = nonEmptyText(block.matters);
  if (!happened && !matters) return null;

  const doc = document.createElement("div");
  doc.className = "pb-story-doc";

  if (happened) {
    const beat = document.createElement("div");
    beat.className = "pb-story-beat";
    const eye = document.createElement("span");
    eye.className = "pb-eyebrow";
    eye.textContent = "What happened";
    const p = document.createElement("p");
    appendInlineMultiline(p, happened, links);
    beat.append(eye, p);
    doc.appendChild(beat);
  }
  if (matters) {
    const beat = document.createElement("div");
    beat.className = "pb-story-beat pb-story-matters";
    const eye = document.createElement("span");
    eye.className = "pb-eyebrow";
    eye.textContent = "Why it matters";
    const p = document.createElement("p");
    appendInlineMultiline(p, matters, links);
    beat.append(eye, p);
    doc.appendChild(beat);
  }
  if (Array.isArray(block.rulings) && block.rulings.length > 0) {
    const rulings = block.rulings.filter((r) => typeof r === "string" && r.trim());
    if (rulings.length > 0) {
      const det = document.createElement("details");
      det.className = "pb-fold";
      det.appendChild(buildFoldSummary(`Your standing words (${rulings.length})`));
      const inner = document.createElement("div");
      inner.className = "pb-fold-body";
      for (const r of rulings) {
        const bq = document.createElement("blockquote");
        bq.className = "pb-quote";
        appendInlineMultiline(bq, r, links);
        inner.appendChild(bq);
      }
      det.appendChild(inner);
      doc.appendChild(det);
    }
  }
  return doc;
}

function renderBeforeAfterBlock(block, links = null) {
  const buildSide = (side, defaultLabel, isAfter) => {
    const box = document.createElement("div");
    box.className = isAfter ? "pb-ba-side pb-ba-after" : "pb-ba-side";
    const eye = document.createElement("span");
    eye.className = "pb-eyebrow";
    if (typeof side === "string") {
      eye.textContent = defaultLabel;
      box.append(eye, renderProse(side, links));
    } else if (side && typeof side === "object") {
      eye.textContent = nonEmptyText(side.label) || defaultLabel;
      box.append(eye, renderImageFigure(side, links));
    }
    return box;
  };

  if (block.before == null && block.after == null) return null;
  const pair = document.createElement("div");
  pair.className = "pb-ba";
  pair.append(
    buildSide(block.before, "Before", false),
    buildSide(block.after, "After", true)
  );
  return nonEmptyText(block.caption)
    ? wrapVisualFigure(pair, block.caption, "before_after", links)
    : pair;
}

function renderLinksBlock(block, links = null) {
  const raw = Array.isArray(block.items)
    ? block.items
    : Array.isArray(block.links)
      ? block.links
      : [];
  const ul = document.createElement("ul");
  ul.className = "pb-links-list";

  for (const item of raw) {
    if (!item || typeof item !== "object") continue;
    const rawHref = item.href || item.url || item.target || "";
    const href =
      !item.href && !item.url && item.target
        ? resolveLinkTarget(item.target, links)
        : resolveSafeHref(rawHref);
    const label = nonEmptyText(item.label) || nonEmptyText(item.title) || (href ? urlLabel(href) : "");
    if (!label) continue;
    const li = document.createElement("li");
    li.className = "pb-links-item";
    if (href) {
      li.appendChild(createSafeLink(href, label));
    } else {
      const span = document.createElement("span");
      span.textContent = label;
      li.appendChild(span);
    }
    const note = nonEmptyText(item.note) || nonEmptyText(item.description);
    if (note) {
      const meta = document.createElement("span");
      meta.className = "pb-links-note";
      appendInline(meta, note, links);
      li.appendChild(meta);
    }
    ul.appendChild(li);
  }
  return ul.childNodes.length > 0 ? ul : null;
}

function renderStatusBlock(block, links = null) {
  if (Array.isArray(block.items) && block.items.length > 0) {
    const ul = document.createElement("ul");
    ul.className = "pb-status-list";
    for (const item of block.items) {
      if (!item || typeof item !== "object") continue;
      const tone = statusTone(item.state);
      const li = document.createElement("li");
      li.className = "pb-status-item";
      li.dataset.tone = tone;
      const pill = document.createElement("span");
      pill.className = "badge pb-status-pill";
      pill.dataset.tone = tone;
      pill.textContent = nonEmptyText(item.state) || "status";
      const body = document.createElement("div");
      body.className = "pb-status-body";
      if (nonEmptyText(item.label)) {
        const strong = document.createElement("strong");
        appendInline(strong, item.label, links);
        body.appendChild(strong);
      }
      if (nonEmptyText(item.text)) {
        const span = document.createElement("span");
        appendInline(span, item.text, links);
        body.appendChild(span);
      }
      li.append(pill, body);
      ul.appendChild(li);
    }
    return ul.childNodes.length > 0 ? ul : null;
  }

  const statusText = nonEmptyText(block.status);
  const changedText = nonEmptyText(block.changed);
  const nextText = nonEmptyText(block.next);
  const whyText = nonEmptyText(block.why);
  const plainText = nonEmptyText(block.text);
  const stateText = nonEmptyText(block.state);

  if (statusText || changedText || nextText) {
    const tone = nonEmptyText(block.tone)
      ? normalizeTone(block.tone)
      : statusTone(stateText || statusText);
    const box = document.createElement("div");
    box.className = "pb-glance";
    box.dataset.tone = tone;
    const addRow = (label, text, cls) => {
      if (!text) return;
      const row = document.createElement("div");
      row.className = `decision-glance-row ${cls}`;
      const eye = document.createElement("span");
      eye.className = "pb-eyebrow";
      eye.textContent = label;
      const p = document.createElement("p");
      appendInline(p, text, links);
      row.append(eye, p);
      box.appendChild(row);
    };
    addRow("Status", statusText, "glance-status");
    addRow("What changed", changedText, "glance-changed");
    addRow("Next", nextText ? (whyText ? `${nextText} — ${whyText}` : nextText) : "", "glance-next");
    if (plainText && plainText !== statusText && plainText !== nextText) {
      addRow("Note", plainText, "glance-note");
    }
    return box;
  }

  if (!stateText && !plainText) return null;
  const labelText = stateText || "waiting";
  const tone = statusTone(labelText);
  const p = document.createElement("p");
  p.className = "pb-status-line";
  p.dataset.tone = tone;
  const pill = document.createElement("span");
  pill.className = "badge pb-status-pill";
  pill.dataset.tone = tone;
  pill.textContent = labelText;
  p.appendChild(pill);
  if (plainText) {
    const span = document.createElement("span");
    appendInline(span, plainText, links);
    p.appendChild(span);
  }
  return p;
}

function buildFoldSummary(titleText, subText = "") {
  const summary = document.createElement("summary");
  summary.className = "pb-fold-summary";

  const head = document.createElement("span");
  head.className = "pb-fold-head";
  const strong = document.createElement("strong");
  strong.textContent = titleText;
  head.appendChild(strong);
  if (subText) {
    const sub = document.createElement("span");
    sub.className = "pb-fold-sub";
    sub.textContent = subText;
    head.appendChild(sub);
  }

  const cue = document.createElement("span");
  cue.className = "pb-fold-cue";
  cue.setAttribute("aria-hidden", "true");
  const svg = svgEl("svg", {
    class: "pb-fold-chevron",
    viewBox: "0 0 16 16",
    fill: "none",
    stroke: "currentColor",
    "stroke-width": "1.75",
    "stroke-linecap": "round",
    "stroke-linejoin": "round",
  });
  svg.appendChild(svgEl("path", { d: "M4 6l4 4 4-4" }));
  cue.appendChild(svg);

  summary.append(head, cue);
  return summary;
}

function renderStaticOptionsBlock(block, links = null) {
  if (!Array.isArray(block.options) || block.options.length === 0) return null;
  const wrap = document.createElement("div");
  wrap.className = "pb-static-options";
  for (const opt of block.options) {
    if (!opt || typeof opt !== "object" || !nonEmptyText(opt.label)) continue;
    const item = document.createElement("div");
    item.className = "pb-static-option";
    const isRec = block.recommended && opt.label === block.recommended;
    if (isRec) item.dataset.recommended = "true";
    const top = document.createElement("div");
    top.className = "pb-compare-header";
    const strong = document.createElement("strong");
    strong.textContent = opt.label;
    top.appendChild(strong);
    if (isRec) {
      const badge = document.createElement("span");
      badge.className = "badge badge-recommended";
      badge.textContent = "Recommended";
      top.appendChild(badge);
    }
    item.appendChild(top);
    if (nonEmptyText(opt.detail)) {
      const p = document.createElement("p");
      p.className = "pb-compare-text";
      appendInline(p, opt.detail, links);
      item.appendChild(p);
    }
    if (nonEmptyText(opt.cost)) {
      const c = document.createElement("p");
      c.className = "pb-static-cost";
      appendInline(c, opt.cost, links);
      item.appendChild(c);
    }
    wrap.appendChild(item);
  }
  return wrap.childNodes.length > 0 ? wrap : null;
}

function renderInner(rawBlock, links = null) {
  const block =
    rawBlock.kind === "visual"
      ? { ...rawBlock, ...normalizeVisualBlock(rawBlock) }
      : rawBlock;

  switch (block.kind) {
    case "text":
      return nonEmptyText(block.text) ? renderProse(block.text, links) : null;
    case "links":
      return renderLinksBlock(block, links);
    case "table":
      return buildTableElement(
        block.columns,
        block.rows,
        nonEmptyText(block.title) || "Decision detail table",
        links
      );
    case "story":
      return renderStoryBlock(block, links);
    case "callout": {
      if (!nonEmptyText(block.text)) return null;
      const box = document.createElement("div");
      box.className = "pb-callout";
      box.dataset.tone = normalizeTone(block.tone);
      if (nonEmptyText(block.title)) {
        const strong = document.createElement("strong");
        strong.className = "pb-callout-title";
        strong.textContent = block.title;
        box.appendChild(strong);
      }
      box.appendChild(renderProse(block.text, links));
      return box;
    }
    case "risk": {
      if (!nonEmptyText(block.text)) return null;
      const box = document.createElement("div");
      box.className = "pb-risk";
      box.dataset.tone = block.tone === "bad" ? "bad" : "warn";
      const mark = document.createElement("span");
      mark.className = "pb-risk-mark";
      mark.setAttribute("aria-hidden", "true");
      mark.textContent = "!";
      const body = document.createElement("div");
      body.className = "pb-risk-body";
      const strong = document.createElement("strong");
      strong.textContent = nonEmptyText(block.title) || "Risk to weigh";
      body.append(strong, renderProse(block.text, links));
      box.append(mark, body);
      return box;
    }
    case "compare": {
      const grid = renderCompareElement(block.options, links);
      if (!grid) return null;
      return nonEmptyText(block.caption)
        ? wrapVisualFigure(grid, block.caption, "compare", links)
        : grid;
    }
    case "before_after":
      return renderBeforeAfterBlock(block, links);
    case "status":
      return renderStatusBlock(block, links);
    case "options":
      return renderStaticOptionsBlock(block, links);
    case "chart":
      return wrapVisualFigure(renderChartSvgElement(block), block.caption, "chart", links);
    case "diagram": {
      if (block.arch && typeof block.arch === "object") {
        return wrapVisualFigure(
          renderArchBlock(block.arch, nonEmptyText(block.title) || "Architecture diagram", links),
          block.caption,
          "arch",
          links
        );
      }
      const format = block.format === "dot" ? "dot" : "mermaid";
      const source = typeof block.source === "string" ? block.source : "";
      const parsed = parseSimpleFlow(format, source);
      if (parsed) {
        if (Array.isArray(parsed.groups) && parsed.groups.length > 0) {
          const stack = document.createElement("div");
          stack.className = "pb-diagram-groups";
          for (const grp of parsed.groups) {
            const section = document.createElement("div");
            section.className = "pb-diagram-group";
            const heading = document.createElement("h4");
            heading.className = "pb-diagram-group-title";
            heading.textContent = grp.title;
            const { svg } = renderDirectedGraphSvg(grp.nodes, grp.edges, grp.title);
            section.append(heading, createDiagramStage(svg));
            stack.appendChild(section);
          }
          return wrapVisualFigure(stack, block.caption, format, links);
        }
        const { svg } = renderDirectedGraphSvg(
          parsed.nodes,
          parsed.edges,
          nonEmptyText(block.title) || nonEmptyText(block.caption) || `${format} diagram`
        );
        return wrapVisualFigure(createDiagramStage(svg), block.caption, format, links);
      }
      return wrapVisualFigure(renderCodeElement(source, format), block.caption, format, links);
    }
    case "code":
      return wrapVisualFigure(
        renderCodeElement(block.source || "", block.language || ""),
        block.caption,
        "code",
        links
      );
    case "image":
      return renderImageFigure(block, links);
    case "custom":
      return renderCustomBlock(block);
    default:
      return null;
  }
}

function renderBlockCard(block, bare = false, links = null) {
  const inner = renderInner(block, links);
  if (!inner) return null;

  const section = document.createElement(bare ? "div" : "section");
  section.className = bare ? "pb-tab-inner" : "pb-block";
  section.dataset.blockKind = block.kind;
  if (typeof block.id === "string" && block.id) {
    section.dataset.blockId = block.id;
  }

  if (block.kind === "callout" || block.kind === "risk") {
    section.appendChild(inner);
    return section;
  }

  if (!bare && nonEmptyText(block.title)) {
    const h = document.createElement("h3");
    h.className = "pb-block-title";
    h.textContent = block.title;
    section.appendChild(h);
  }

  const hasIntro =
    !bare &&
    !block.fold &&
    nonEmptyText(block.text) &&
    block.kind !== "text" &&
    block.kind !== "status";
  if (hasIntro) {
    const intro = document.createElement("p");
    intro.className = "pb-block-intro";
    appendInlineMultiline(intro, block.text, links);
    section.appendChild(intro);
  }

  section.appendChild(inner);
  return section;
}

function renderGroup(groupName, members, links = null) {
  const section = document.createElement("section");
  section.className = "pb-block pb-tabs";
  section.dataset.blockKind = "group";

  const head = document.createElement("div");
  head.className = "pb-tabs-head";
  const h = document.createElement("h3");
  h.className = "pb-block-title";
  h.textContent = groupName;
  const tablist = document.createElement("div");
  tablist.className = "pb-tablist";
  tablist.setAttribute("role", "tablist");
  head.append(h, tablist);

  const panel = document.createElement("div");
  panel.className = "pb-tabpanel";
  panel.setAttribute("role", "tabpanel");

  const renderedMembers = members
    .map((m) => ({
      label: nonEmptyText(m.tab) || nonEmptyText(m.title) || m.kind.replace(/_/g, " "),
      el: renderBlockCard(m, true, links),
    }))
    .filter((entry) => entry.el !== null);

  if (renderedMembers.length === 0) return null;

  const activate = (idx) => {
    const btns = tablist.querySelectorAll("button");
    btns.forEach((b, i) => {
      b.setAttribute("aria-selected", i === idx ? "true" : "false");
      b.classList.toggle("is-active", i === idx);
    });
    panel.replaceChildren(renderedMembers[idx].el);
  };

  renderedMembers.forEach((entry, idx) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.setAttribute("role", "tab");
    btn.className = "pb-tab-btn";
    btn.textContent = entry.label;
    btn.addEventListener("click", () => activate(idx));
    tablist.appendChild(btn);
  });

  activate(0);
  section.append(head, panel);
  return section;
}

/**
 * Render an ordered array of ccu page blocks into a DOM DocumentFragment.
 *
 * @param {Array<Record<string, unknown>>} blocks
 * @param {{ links?: Record<string, string | null> | null }} [options]
 * @returns {DocumentFragment}
 */
export function renderBlocks(blocks, options = {}) {
  const frag = document.createDocumentFragment();
  if (!Array.isArray(blocks) || blocks.length === 0) return frag;
  const links = options && hasLinkMap(options.links) ? options.links : null;

  const seenGroups = new Set();

  for (let i = 0; i < blocks.length; i += 1) {
    const block = blocks[i];
    if (!block || typeof block !== "object" || typeof block.kind !== "string") {
      continue;
    }

    const groupName = nonEmptyText(block.group);
    if (groupName) {
      if (seenGroups.has(groupName)) continue;
      seenGroups.add(groupName);
      const members = blocks.filter(
        (b) => b && typeof b === "object" && nonEmptyText(b.group) === groupName
      );
      const groupEl = renderGroup(groupName, members, links);
      if (groupEl) frag.appendChild(groupEl);
      continue;
    }

    if (block.fold === true) {
      const inner = renderBlockCard(block, true, links);
      if (!inner) continue;
      const details = document.createElement("details");
      details.className = "pb-block pb-fold";
      details.dataset.blockKind = block.kind;
      const showSub =
        nonEmptyText(block.text) &&
        block.kind !== "text" &&
        block.kind !== "callout" &&
        block.kind !== "risk" &&
        block.kind !== "status"
          ? block.text
          : "";
      const summary = buildFoldSummary(
        nonEmptyText(block.title) || block.kind.replace(/_/g, " "),
        showSub
      );
      const body = document.createElement("div");
      body.className = "pb-fold-body";
      body.appendChild(inner);
      details.append(summary, body);
      frag.appendChild(details);
      continue;
    }

    const card = renderBlockCard(block, false, links);
    if (card) frag.appendChild(card);
  }

  return frag;
}
