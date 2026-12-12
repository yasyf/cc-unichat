import hljs from "./vendor/highlight.js@11.12.0/highlight.min.js";

const HLJS = new URL("./vendor/highlight.js@11.12.0/", import.meta.url);
const ARCH_MAP = new URL("./node_modules/cc-ui/dist/arch-map.js", import.meta.url);
const MERMAID = new URL("./vendor/mermaid@12.3.0/mermaid.esm.min.mjs", import.meta.url);
const VEGA_EMBED = new URL("./vendor/vega-embed@7.3.0/vega-embed.min.mjs", import.meta.url);
const VIZ = new URL("./vendor/viz@3.31.0/viz.js", import.meta.url);
const RAW = new Set(["json", "jsonc", "json5", "jsonl", "ndjson", "yaml", "yml", "csv", "tsv", "log", "logs", "console", "terminal", "shell-session", "sh-session", "pwsh-session", "output", "stdout", "stderr", "traceback", "pytb", "stacktrace"]);
const GRAMMAR_FILES = { proto: "protobuf", plain: "plaintext" };
const SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif";
const MONO = "Menlo, ui-monospace, SFMono-Regular, monospace";
const CATEGORICAL = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"];
const INK = "#0b0b0b";
const MUTED = "#52514e";
const WIDEST = 960;
const CHART = {
  background: "#fcfcfb",
  font: SANS,
  padding: 8,
  view: { stroke: null },
  range: { category: CATEGORICAL },
  axis: { domainColor: "#c9c8c4", gridColor: "#ecebe8", tickColor: "#c9c8c4", labelColor: MUTED, titleColor: MUTED, labelFontSize: 11, titleFontSize: 11, titleFontWeight: 500 },
  axisX: { labelAngle: 0, labelOverlap: true },
  legend: { labelColor: MUTED, titleColor: MUTED, labelFontSize: 11, titleFontSize: 11 },
  title: { color: INK, fontSize: 13, fontWeight: 600, anchor: "start" },
  mark: { tooltip: true, color: CATEGORICAL[0] },
  bar: { cornerRadiusEnd: 4 },
  line: { strokeWidth: 2 },
  point: { size: 64, filled: true },
};
const MERMAID_THEME = {
  fontFamily: SANS,
  fontSize: "15px",
  primaryColor: "#f6f8fa",
  primaryBorderColor: "#afb8c1",
  primaryTextColor: INK,
  secondaryColor: "#ffffff",
  tertiaryColor: "#fbfbfa",
  edgeLabelBackground: "#ffffff",
  clusterBkg: "#fbfbfa",
  clusterBorder: "#d1d9e0",
  lineColor: MUTED,
  textColor: INK,
  useGradient: false,
  dropShadow: "none",
};
const MERMAID_CSS = `.node rect{rx:6px;ry:6px}.edgeLabel,.edgeLabel p{color:${MUTED};font-size:13px}.labelBkg{background:#fff}`;
const DOT_FONT = { fontname: "Helvetica,Arial,sans-serif", fontsize: 12 };
const CSS = `
.visual-code{margin:0;padding:8px 12px;width:max-content;max-width:760px;box-sizing:border-box;font:12.5px/1.5 ${MONO};color:#1f2328;background:#f6f8fa;border:1px solid #d1d9e0;border-radius:6px;white-space:pre-wrap;overflow-wrap:anywhere;tab-size:4}
.visual-code>code.hljs{display:block;padding:0;background:none;font:inherit;overflow:visible}
.visual-compare{display:flex;flex-wrap:wrap;gap:10px;align-items:stretch;max-width:1180px;font:13px/1.45 ${SANS};color:#1f2328}
.visual-option{flex:0 1 auto;min-width:200px;max-width:560px;display:flex;flex-direction:column;border:1px solid #d1d9e0;border-radius:8px;background:#fff;overflow:hidden}
.visual-option.recommended{border:2px solid #1a7f37}
.visual-option>header{font-weight:600;padding:6px 10px;background:#f6f8fa;border-bottom:1px solid #d1d9e0}
.visual-option.recommended>header{background:#dafbe1}
.visual-option>header>span{margin-left:8px;font-weight:500;font-size:11px;color:#1a7f37}
.visual-option .visual-code{width:auto;max-width:540px;border:0;border-radius:0;background:#f6f8fa}
.visual-option>ul{margin:0;padding:6px 10px 8px 24px}
.visual-option>ul>li.plus::marker{content:"+  ";color:#1a7f37;font-weight:700}
.visual-option>ul>li.minus::marker{content:"\\2212  ";color:#cf222e;font-weight:700}
.visual-scroll-more{box-shadow:inset -22px 0 18px -18px rgba(34,43,41,.28)}
.visual-scroll-cue{display:none;position:sticky;right:0;float:right;margin-top:4px;padding:1px 7px;border-radius:999px;background:#eef3ee;border:1px solid #d4dfd5;color:#266b5c;font:500 10px/1.5 ${SANS};pointer-events:none}
.visual-scroll-more>.visual-scroll-cue{display:inline-block}
.smap svg g.strip:has(> .k-ink3 ~ .k-ink3 ~ .k-ink3){transform-box:fill-box;transform-origin:left center;transform:scale(.7)}
:root[data-print] .smap svg .bd.pass .face{fill:var(--wb-green-soft);stroke:var(--wb-green)}
:root[data-print] .smap svg .bd.pass .t-ink3{fill:var(--wb-green)}
:root[data-print] .smap svg .bub path{fill:color-mix(in srgb,var(--wb-marker) 13%,var(--wb-paper));stroke:var(--wb-marker)}
:root[data-print] .smap svg .bub text{fill:var(--wb-marker)}
:root[data-print] .smap svg .pill.warn rect{fill:var(--wb-amber-soft)}
:root[data-print] .smap-storyline{display:block;margin-top:6px;padding-top:6px;border-top:1px solid var(--wb-line)}
:root[data-print] .smap-readout>.smap-storyline:first-child,:root[data-print] .smap-readout>.smap-hint:first-child+.smap-storyline{margin-top:0;padding-top:0;border-top:0}
:root[data-print] .smap-story-dot{display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:6px;vertical-align:1px;background:var(--wb-ink-3)}
:root[data-print] .smap-story-dot.ok{background:var(--wb-green)}
:root[data-print] .smap-story-dot.fail{background:var(--wb-red)}
:root[data-print] .smap-story-dot.pending{background:var(--wb-amber)}
`;

// A target repo lists grammars under [site] grammars in its .claude/unichat/config.toml; the daemon serves them at
// /local/grammars/<name>. Each is an ES module whose default export takes highlight.js and registers its languages.
// LOCAL resolves to the names of the grammars that failed to load, each logged.
const failed = (name) => (error) => console.error(`grammar ${name} failed to load:`, error) ?? [name];
export const LOCAL = fetch(new URL("./local/grammars/", import.meta.url))
  .then((listed) => listed.json())
  .then((names) => Promise.all(names.map((name) => import(new URL(`./local/grammars/${name}`, import.meta.url)).then((loaded) => (loaded.default(hljs), [])).catch(failed(name)))))
  .then((each) => each.flat(), failed("list"));

const styled = new WeakMap();
const scrollWatchers = new WeakMap();
let mermaidLoaded;
let vizLoaded;
let mermaidCount = 0;

function style(document) {
  if (!styled.has(document)) {
    const sheet = Object.assign(document.createElement("link"), { rel: "stylesheet", href: new URL("github.min.css", HLJS).href });
    const loaded = new Promise((resolve) => sheet.addEventListener("load", resolve, { once: true }));
    document.head.append(sheet, Object.assign(document.createElement("style"), { textContent: CSS }));
    styled.set(document, loaded);
  }
  return styled.get(document);
}

async function grammar(name) {
  if (!name) return null;
  await LOCAL;
  if (hljs.getLanguage(name)) return name;
  try {
    hljs.registerLanguage(name, (await import(new URL(`languages/${GRAMMAR_FILES[name] ?? name}.min.js`, HLJS))).default);
    return name;
  } catch {
    return null;
  }
}

async function code(document, name, source) {
  const text = source.replace(/\n+$/, "");
  const language = await grammar(name.toLowerCase());
  const pre = Object.assign(document.createElement("pre"), { className: "visual-code" });
  const lit = language ? hljs.highlight(text, { language }) : hljs.highlightAuto(text);
  pre.innerHTML = `<code class="hljs">${lit.value}</code>`;
  return pre;
}

export async function lines(path, texts) {
  await style(document);
  const language = (await grammar(path.split("/").pop().split(".").pop().toLowerCase())) ?? "plaintext";
  const open = [];
  return hljs.highlight(texts.join("\n"), { language, ignoreIllegals: true }).value.split("\n").map((line) => {
    const opened = open.join("");
    for (const [tag] of line.matchAll(/<span[^>]*>|<\/span>/g)) tag === "</span>" ? open.pop() : open.push(tag);
    return opened + line + "</span>".repeat(open.length);
  });
}

async function compare(document, source) {
  const { options } = JSON.parse(source);
  const grid = Object.assign(document.createElement("div"), { className: "visual-compare" });
  for (const option of options) {
    const panel = Object.assign(document.createElement("section"), { className: `visual-option${option.recommended ? " recommended" : ""}` });
    const header = Object.assign(document.createElement("header"), { textContent: option.name });
    if (option.recommended) header.append(Object.assign(document.createElement("span"), { textContent: "recommended" }));
    panel.append(header);
    if (option.code) panel.append(await code(document, option.language ?? "", option.code));
    if (option.points?.length) {
      const list = document.createElement("ul");
      for (const point of option.points) {
        const sign = point.match(/^([+-])\s+/);
        list.append(Object.assign(document.createElement("li"), { className: sign ? (sign[1] === "+" ? "plus" : "minus") : "", textContent: sign ? point.slice(sign[0].length) : point }));
      }
      panel.append(list);
    }
    grid.append(panel);
  }
  return grid;
}

function chartWidth(host) {
  const doc = host.ownerDocument;
  if (doc.documentElement.hasAttribute("data-print")) return 680;
  const win = doc.defaultView;
  if (host.id === "visual-expanded") return Math.min(1080, Math.max(300, (win?.innerWidth || 1080) - 104));
  if (host.clientWidth > 0) {
    const pad = win.getComputedStyle(host);
    const inner = host.clientWidth - parseFloat(pad.paddingLeft) - parseFloat(pad.paddingRight);
    return Math.min(WIDEST, Math.max(240, Math.floor(inner)));
  }
  const screenW = doc.getElementById("screen")?.clientWidth || win?.innerWidth || 720;
  return Math.min(WIDEST, Math.max(240, Math.floor(screenW - (screenW <= 680 ? 104 : 120))));
}

function categoryLabels(spec, channel) {
  const values = spec.data?.values;
  if (!Array.isArray(values) || !channel?.field) return [];
  const seen = new Set();
  for (const row of values) {
    if (row && row[channel.field] != null) seen.add(String(row[channel.field]));
  }
  return [...seen];
}

function isCategorical(channel, labels) {
  if (!channel?.field) return false;
  if (channel.type === "nominal" || channel.type === "ordinal") return true;
  if (!channel.type) return labels.some((s) => Number.isNaN(Number(s)));
  return false;
}

function isQuantitative(channel) {
  return Boolean(channel?.field || channel?.aggregate) && (!channel.type || channel.type === "quantitative");
}

function wrapExpr(maxChars) {
  return `length(datum.label) > ${maxChars} ? split(replace(datum.label, /(.{1,${maxChars}})\\s+/g, '$1\\n'), '\\n') : datum.label`;
}

function wrapTitle(title, maxChars) {
  if (typeof title !== "string" || title.length <= maxChars) return title;
  const lines = [];
  for (const word of title.split(/\s+/)) {
    const last = lines.at(-1);
    if (!last || last.length + 1 + word.length > maxChars) lines.push(word);
    else lines[lines.length - 1] = `${last} ${word}`;
  }
  return lines.length > 1 ? lines : title;
}

function horizontalBar(enc, cat, num, labels, targetWidth, hasHeight) {
  const narrow = targetWidth < 400;
  const count = labels.length;
  const maxLen = labels.reduce((m, s) => Math.max(m, s.length), 0);
  const labelLimit = Math.round(targetWidth * (narrow ? 0.44 : 0.36));
  const wrapChars = Math.max(12, Math.floor(labelLimit / 6.2));
  const wrapped = maxLen > wrapChars;
  const xTitleMax = Math.max(16, Math.floor((targetWidth - labelLimit - 24) / 6.2));
  const rawTitle = num.title ?? num.axis?.title;
  const encoding = {
    ...enc,
    x: {
      ...num,
      ...(typeof rawTitle === "string" ? { title: wrapTitle(rawTitle, xTitleMax) } : {}),
      axis: { tickCount: narrow ? 4 : 6, labelOverlap: true, ...num.axis },
    },
    y: {
      ...cat,
      axis: {
        labelLimit,
        labelLineHeight: 13,
        labelOverlap: false,
        ...(wrapped ? { labelExpr: wrapExpr(wrapChars) } : {}),
        ...cat.axis,
      },
    },
  };
  const extra = narrow && typeof rawTitle === "string" && rawTitle.length > xTitleMax ? 78 : 64;
  const height = !hasHeight && count > 1 ? Math.max(180, Math.min(520, count * (wrapped ? 44 : 36) + extra)) : undefined;
  return { encoding, height };
}

function adaptChart(spec, targetWidth) {
  if (!spec.mark && !spec.layer) return spec;
  const next = { ...spec };
  if (next.width == null) next.width = targetWidth;
  else if (typeof next.width === "number") next.width = Math.min(next.width, targetWidth);
  const markType = typeof next.mark === "string" ? next.mark : next.mark?.type;
  const enc = next.encoding;
  const narrow = targetWidth < 400;
  if (enc) {
    const xLabels = categoryLabels(next, enc.x);
    const yLabels = categoryLabels(next, enc.y);
    const estPlotW = Math.max(120, (typeof next.width === "number" ? next.width : targetWidth) - 70);
    if (markType === "bar" && !next.layer && enc.x && enc.y && !enc.xOffset && !enc.x2 && isCategorical(enc.x, xLabels) && isQuantitative(enc.y)) {
      const count = xLabels.length;
      const maxLen = xLabels.reduce((m, s) => Math.max(m, s.length), 0);
      const slotW = estPlotW / Math.max(1, count);
      if (count > 1 && (maxLen * 6.5 + 14 > slotW || maxLen >= 14 || count > 7)) {
        const adapted = horizontalBar(enc, enc.x, enc.y, xLabels, targetWidth, next.height != null);
        next.encoding = adapted.encoding;
        if (adapted.height != null) next.height = adapted.height;
      }
    } else if (markType === "bar" && !next.layer && enc.x && enc.y && isCategorical(enc.y, yLabels) && isQuantitative(enc.x)) {
      const adapted = horizontalBar(enc, enc.y, enc.x, yLabels, targetWidth, next.height != null);
      next.encoding = adapted.encoding;
      if (adapted.height != null) next.height = adapted.height;
    } else if (enc.x && isCategorical(enc.x, xLabels)) {
      const count = xLabels.length;
      const maxLen = xLabels.reduce((m, s) => Math.max(m, s.length), 0);
      const slotW = estPlotW / Math.max(1, count);
      if (count > 1 && maxLen * 6.5 + 14 > slotW) {
        next.encoding = {
          ...enc,
          x: {
            ...enc.x,
            axis: {
              labelAngle: -35,
              labelAlign: "right",
              labelBaseline: "top",
              labelOverlap: false,
              labelLimit: Math.round(targetWidth * 0.45),
              ...enc.x.axis,
            },
          },
        };
      }
    }
  }
  if (next.height == null) next.height = narrow ? 220 : 260;
  if (!next.autosize && typeof next.width === "number" && typeof next.height === "number" && !next.facet && !next.repeat && !next.hconcat && !next.vconcat && !next.concat) {
    next.autosize = { type: "fit", contains: "padding" };
  }
  return next;
}

function watchScrollable(host) {
  if (host.ownerDocument.documentElement.hasAttribute("data-print")) return;
  scrollWatchers.get(host)?.();
  let cue = host.querySelector(":scope > .visual-scroll-cue");
  if (!cue) {
    cue = Object.assign(host.ownerDocument.createElement("span"), { className: "visual-scroll-cue", textContent: "Scroll →" });
    cue.setAttribute("aria-hidden", "true");
    host.append(cue);
  }
  const update = () => {
    const more = host.scrollWidth - host.clientWidth > 2 && host.scrollLeft + host.clientWidth < host.scrollWidth - 2;
    host.classList.toggle("visual-scroll-more", more);
  };
  const ro = new ResizeObserver(update);
  ro.observe(host);
  host.addEventListener("scroll", update, { passive: true });
  requestAnimationFrame(update);
  scrollWatchers.set(host, () => {
    ro.disconnect();
    host.removeEventListener("scroll", update);
  });
}

async function chart(host, source) {
  const spec = JSON.parse(source);
  const { default: embed } = await import(VEGA_EMBED);
  const sized = adaptChart(spec, chartWidth(host));
  await embed(host, sized, { actions: false, renderer: "svg", config: CHART, mode: "vega-lite" });
  if (host.ownerDocument.documentElement.hasAttribute("data-print")) host.classList.remove("fit-x", "fit-y");
  watchScrollable(host);
}

function loadMermaid() {
  return (mermaidLoaded ??= import(MERMAID).then(({ default: diagrams }) => {
    diagrams.initialize({
      startOnLoad: false,
      securityLevel: "strict",
      theme: "base",
      themeVariables: MERMAID_THEME,
      themeCSS: MERMAID_CSS,
      fontFamily: SANS,
      flowchart: { padding: 12, nodeSpacing: 20, rankSpacing: 28, wrappingWidth: 170, diagramPadding: 4 },
      sequence: { actorMargin: 40, boxMargin: 6, messageMargin: 28, mirrorActors: false },
    });
    return diagrams;
  }).catch((error) => {
    mermaidLoaded = undefined;
    throw error;
  }));
}

function loadViz() {
  return (vizLoaded ??= import(VIZ).then(({ instance }) => instance()).catch((error) => {
    vizLoaded = undefined;
    throw error;
  }));
}

export function warm() {
  loadMermaid().catch(() => {});
  loadViz().catch(() => {});
}

async function mermaid(host, source) {
  const { svg } = await (await loadMermaid()).render(`visual-mermaid-${++mermaidCount}`, source);
  host.innerHTML = svg;
  const drawn = host.querySelector("svg");
  drawn.removeAttribute("width");
  drawn.style.width = `${Math.min(drawn.viewBox.baseVal.width, WIDEST)}px`;
  drawn.style.maxWidth = "100%";
}

async function dot(host, source) {
  const drawn = (await loadViz()).renderSVGElement(source, { graphAttributes: DOT_FONT, nodeAttributes: DOT_FONT, edgeAttributes: { ...DOT_FONT, fontsize: 11 } });
  drawn.style.maxWidth = "100%";
  drawn.style.height = "auto";
  host.replaceChildren(drawn);
}

function archFocus(doc) {
  const id = doc.start?.node;
  if (!id) return null;
  const parent = {};
  const walk = (list, up) => {
    for (const n of list || []) {
      parent[n.id] = up;
      walk(n.nodes, n.id);
    }
  };
  walk(doc.nodes, null);
  const p = parent[id];
  return p == null ? null : (parent[p] ?? null);
}

async function arch(host, source) {
  const { mount, project } = await import(ARCH_MAP);
  const parsed = JSON.parse(source);
  const drawn = mount(host, parsed, { key: false });
  await drawn.ready;
  if (drawn.problems.length) throw new Error(drawn.problems.join("; "));
  if (!host.ownerDocument.documentElement.hasAttribute("data-print")) return;
  const smap = host.querySelector(".smap");
  const svg = smap?.querySelector(".smap-svg");
  const canvas = smap?.querySelector(".smap-canvas");
  const inside = smap?.classList.contains("inside");
  const bb = svg?.querySelector(inside ? ".inside-layer" : ".overview")?.getBBox();
  if (bb && bb.width > 0 && bb.height > 0 && canvas) {
    const pad = inside ? Math.max(8, Math.min(bb.width, bb.height) * 0.08) : 20;
    const vw = bb.width + pad * 2, vh = bb.height + pad * 2;
    const want = `${bb.x - pad} ${bb.y - pad} ${vw} ${vh}`, ratio = `${Math.ceil(vw)} / ${Math.ceil(vh)}`;
    const lock = () => {
      if (svg.getAttribute("viewBox") !== want) svg.setAttribute("viewBox", want);
      if (canvas.style.aspectRatio !== ratio) canvas.style.aspectRatio = ratio;
    };
    lock();
    new MutationObserver(lock).observe(svg, { attributes: true, attributeFilter: ["viewBox"] });
  }
  const readout = smap?.querySelector(".smap-readout");
  const active = !parsed.start?.node ? parsed.start?.story : null;
  const stories = (project(parsed, archFocus(parsed)).stories || []).filter((s) => s.steps?.length && s.id !== active);
  if (readout && stories.length) {
    const doc = host.ownerDocument;
    const attach = () => {
      if (readout.querySelector(".smap-storyline")) return;
      for (const s of stories) {
        const block = Object.assign(doc.createElement("div"), { className: "smap-storyline" });
        block.dataset.story = s.id;
        if (s.tone) block.append(Object.assign(doc.createElement("span"), { className: `smap-story-dot ${s.tone}` }));
        const heading = s.label && s.title && s.label !== s.title ? `${s.label}: ${s.title}` : (s.title || s.label);
        block.append(Object.assign(doc.createElement("b"), { textContent: heading }), " ");
        const ol = doc.createElement("ol");
        s.steps.forEach((step, idx) => {
          const cls = step.mark === "risk" ? "risk" : step.mark === "stop" ? "stop" : "";
          const li = Object.assign(doc.createElement("li"), { className: cls });
          li.append(Object.assign(doc.createElement("span"), { className: "n", textContent: String(idx + 1) }), step.say);
          ol.append(li);
        });
        block.append(ol);
        readout.append(block);
      }
    };
    attach();
    new MutationObserver(attach).observe(readout, { childList: true });
  }
}

export async function draw(host, kind, source) {
  const document = host.ownerDocument;
  await style(document);
  const [base, language = ""] = kind.split(":");
  host.dataset.kind = base;
  switch (base) {
    case "code":
      if (RAW.has(language.toLowerCase())) throw new Error(`a ${language} fence is raw data or tool output, which a picture shows nothing of: draw a mermaid flow, a compare, a table or a chart, or no picture`);
      host.replaceChildren(await code(document, language, source));
      return;
    case "compare":
      host.replaceChildren(await compare(document, source));
      return;
    case "chart":
      return chart(host, source);
    case "mermaid":
      return mermaid(host, source);
    case "dot":
      return dot(host, source);
    case "arch":
      return arch(host, source);
  }
  throw new Error(`${kind} is no kind of visual: code, arch, mermaid, dot, chart or compare`);
}
