import * as React from "react";
import { cn } from "cn";
import type {
  ArchDoc,
  BeforeAfterImage,
  Block,
  CompareOption,
  DocOption,
  Glance,
  PageDoc,
  PrSections,
  StatusItem,
  StatusState,
  StoryBeat,
  TableCell,
  TableRow,
  VisualRenderer,
} from "cc-ui";
import { isRecord, nonEmptyText } from "./types";

export type LinkMap = Readonly<Record<string, string | null | undefined>>;
export type Tone = "plain" | "info" | "good" | "warn" | "bad";
export interface DecisionGlance { tone?: string | null; status?: string | null; changed?: string | null; next?: string | null }
export interface ChangeDetailSections {
  title?: string | null; description?: string | null;
  summary?: string | null; refresher?: string | null; stored_data?: string | null; surprise?: string | null;
  hate_most?: string | null; show_me?: string | null; plan?: string | null; port?: string | null;
}
export interface ChangeDetail {
  title?: string | null; body?: string | null; sections?: ChangeDetailSections | null;
  files?: readonly string[] | null; checks?: Readonly<Record<string, string>> | null;
  base?: string | null; branch?: string | null; url?: string | null;
  recommended?: string | null; reason?: string | null;
}
export interface ChangeRenderContext { title?: string | null; recommended?: string | null; reason?: string | null; }
export interface PageBlock {
  kind: string; id?: string | null; title?: string | null; text?: string | null; group?: string | null; tab?: string | null; fold?: boolean | null; visual?: string | null;
  change?: string | null; change_detail?: ChangeDetail | null;
  columns?: readonly unknown[] | null; rows?: readonly unknown[] | null; recommended?: string | null; reason?: string | null;
  options?: readonly { label?: string | null; detail?: string | null; cost?: string | null; [key: string]: unknown }[] | null;
  [key: string]: unknown;
}
export interface LinkedPageData {
  id: string; title: string; story: string | null; glance: DecisionGlance | null;
  page_blocks: readonly PageBlock[]; links: LinkMap | null;
}

type Rec = Record<string, unknown>;
type FlowDir = "LR" | "RL" | "TD" | "BT";
type GraphGroup = { id: string; label: string; parentId?: string };
type GraphNode = { id: string; label: string; shape?: "diamond" | "pill" | "cylinder"; group?: string };
type GraphEdge = { from: string; to: string; label: string; dashed: boolean; thick?: boolean; directed?: boolean; bidir?: boolean; invisible?: boolean };
type ParsedFlow = { direction: FlowDir; nodes: GraphNode[]; edges: GraphEdge[]; groups: Array<{ title: string; nodes: GraphNode[]; edges: GraphEdge[] }> | null; inlineGroups?: GraphGroup[] };
type CcPageElement = HTMLElement & { doc: PageDoc | null; visualRenderer: VisualRenderer | null };

export const PageLinkContext = React.createContext<((pageId: string) => void) | null>(null);
export function PageLinkProvider({ onOpenPage, children }: { onOpenPage: ((pageId: string) => void) | null; children: React.ReactNode }) {
  return <PageLinkContext.Provider value={onOpenPage}>{children}</PageLinkContext.Provider>;
}

export const VALID_TONES = new Set<Tone>(["plain", "info", "good", "warn", "bad"]);
export const CHANGE_SECTIONS: ReadonlyArray<readonly [keyof ChangeDetailSections & keyof PrSections, string]> = [
  ["summary", "Summary"], ["refresher", "Refresher"], ["stored_data", "Stored data"], ["surprise", "Biggest surprise"],
  ["hate_most", "What you'll hate most"], ["show_me", "Show me"], ["plan", "Against the plan"], ["port", "Port"],
];
const VALID_STATUS_STATES = new Set<StatusState>(["todo", "pending", "working", "waiting", "blocked", "failed", "done", "skipped", "stopped"]);
const ARCH_KINDS = new Set(["actor", "app", "service", "worker", "store", "log", "external", "artifact", "doc"]);
const ARCH_MEDIA = new Set(["memory", "disk", "bucket", "keys", "pages"]);
const ARCH_STORES = new Set(["store", "log"]);
const PAGE_ID_RE = /^page-dec-([0-9]+)$/;
const LINKED_PAGE_ID_RE = /^page-[A-Za-z0-9._-]+$/;
const RELATIVE_PATH_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~/-]*$/;
const SCHEME_PREFIX_RE = /^[a-zA-Z][a-zA-Z0-9+.-]*:/;
const SAFE_DATA_IMAGE_RE = /^data:image\/(?:png|jpeg|jpg|gif|webp|avif)(?:;[a-z0-9.+-]+=[a-z0-9.+-]+)*(?:;base64)?,/i;
const SVG_NS = "http://www.w3.org/2000/svg";
const NON_FLOW_RE = /^(?:sequenceDiagram|stateDiagram(?:-v2)?|classDiagram|erDiagram|gantt|pie|journey|gitGraph|mindmap|timeline|quadrantChart|requirementDiagram|C4\w+|sankey-beta|xychart-beta|block-beta|packet-beta)\b/i;
const FLOW_DIRECTIVE_RE = /^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b/i;
const FLOW_SHAPES: ReadonlyArray<[string, readonly string[], GraphNode["shape"]]> = [
  ["(((", [")))"], "pill"], ["((", ["))"], "pill"], ["([", ["])"], "pill"], ["[[", ["]]"], undefined],
  ["[(", [")]"], "cylinder"], ["{{", ["}}"], undefined], ["[/", ["/]", "\\]"], undefined], ["[\\", ["\\]", "/]"], undefined],
  ["[", ["]"], undefined], ["(", [")"], undefined], ["{", ["}"], "diamond"], [">", ["]"], undefined],
];
const INLINE_REWRITE_RE = /`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)|<(https?:\/\/[^|>\s]+)\|([^>\r\n]+)>|<(https?:\/\/[^|>\s]+)>/g;

export const asRecs = (v: unknown): Rec[] => (Array.isArray(v) ? v.filter(isRecord) : []);
export const normalizeTone = (v: unknown, fb: Tone = "plain"): Tone => (typeof v === "string" && VALID_TONES.has(v as Tone) ? (v as Tone) : fb);
const normStatusState = (v: unknown, fb: StatusState = "waiting"): StatusState =>
  typeof v === "string" && VALID_STATUS_STATES.has(v as StatusState) ? (v as StatusState) : fb;
const trunc = (s: string, max: number) => (s.length > max ? `${s.slice(0, max - 1)}…` : s);
const escMd = (s: string) => s.replace(/[\[\]]/g, (c) => (c === "[" ? "(" : ")"));
const safeSlug = (raw: string, fb: string): string => {
  const s = raw.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 38);
  return /^[a-z]/.test(s) ? s : `${fb}-${s || "1"}`.slice(0, 40);
};

export function resolveSafeHref(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const t = raw.trim();
  if (!t || /[\u0000-\u001f\u007f\\"'<>]/.test(t) || /\s/.test(t) || t.startsWith("//")) return null;
  const pm = t.match(PAGE_ID_RE);
  if (pm) return `/api/pages/page-dec-${pm[1]}`;
  if (RELATIVE_PATH_RE.test(t) && !t.split("/").includes("..")) return t;
  if (SCHEME_PREFIX_RE.test(t)) {
    try { const u = new URL(t); return u.protocol === "https:" && !u.username && !u.password ? u.href : null; }
    catch { return null; }
  }
  return null;
}

export function resolveLinkTarget(target: string, links: LinkMap | null = null): string | null {
  if (!isRecord(links)) return resolveSafeHref(target);
  return Object.prototype.hasOwnProperty.call(links, target) && typeof links[target] === "string"
    ? resolveSafeHref(links[target]) : null;
}

export function mergeLinkMaps(cardLinks: unknown, pageLinks: unknown): LinkMap | null {
  const hasCard = isRecord(cardLinks), hasPage = isRecord(pageLinks);
  const pageNonEmpty = hasPage && Object.keys(pageLinks).length > 0;
  return hasCard || pageNonEmpty ? { ...(hasCard ? (cardLinks as LinkMap) : {}), ...(hasPage ? (pageLinks as LinkMap) : {}) } : null;
}

export function resolveSafeImageSrc(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const t = raw.trim();
  if (!t || /[\u0000-\u001f\u007f\\]/.test(t) || t.startsWith("//")) return null;
  return SAFE_DATA_IMAGE_RE.test(t) || (t.startsWith("/") && !SCHEME_PREFIX_RE.test(t)) ? t : null;
}

export function parseLinkedPageId(href: unknown): string | null {
  if (typeof href !== "string") return null;
  const m = /^\/api\/pages\/([^/?#]+)$/.exec(href.trim());
  if (!m) return null;
  let decoded: string;
  try { decoded = decodeURIComponent(m[1]); } catch { return null; }
  return LINKED_PAGE_ID_RE.test(decoded) && !decoded.includes("..") ? decoded : null;
}

export function urlLabel(raw: string): string {
  const pr = raw.match(/^https:\/\/github\.com\/[\w.-]+\/([\w.-]+)\/pull\/(\d+)/);
  if (pr) return `${pr[1]}#${pr[2]}`;
  const cm = raw.match(/^https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/commit\/(\w{7})/);
  if (cm) return `commit ${cm[1]}`;
  try { return new URL(raw).hostname; } catch { return raw; }
}

export function normalizeTable(columns: unknown, rows: unknown) {
  const cols = Array.isArray(columns) ? columns.map((c) => (typeof c === "string" ? c : String(c ?? ""))) : [];
  const normRows: Array<{ cells: Array<{ text: string; tone: Tone | null }>; tone: Tone | null }> = [];
  for (const row of Array.isArray(rows) ? rows : []) {
    const isObj = isRecord(row);
    const cells = Array.isArray(row) ? row : isObj && Array.isArray(row.cells) ? (row.cells as unknown[]) : null;
    if (!cells) continue;
    const tone = isObj && VALID_TONES.has(row.tone as Tone) ? (row.tone as Tone) : null;
    const mapped = cells.map((cell) => {
      if (isRecord(cell)) {
        return { text: typeof cell.text === "string" ? cell.text : String(cell.text ?? ""), tone: VALID_TONES.has(cell.tone as Tone) ? (cell.tone as Tone) : null };
      }
      return { text: typeof cell === "string" ? cell : String(cell ?? ""), tone: null };
    });
    if (mapped.some((c) => c.text.trim())) normRows.push({ cells: mapped, tone });
  }
  const hasCols = cols.some((c) => c.trim()), colCount = Math.max(cols.length, ...normRows.map((r) => r.cells.length), 0);
  return normRows.length > 0 && colCount > 0 ? { cols, normRows, hasCols, colCount } : null;
}

export function rewriteLinksForCcPage(raw: unknown, links: LinkMap | null, opts: { plainOnly?: boolean } = {}): string {
  if (typeof raw !== "string" || !raw) return "";
  let inFence = false;
  return raw.replace(/\r/g, "").split("\n").map((line) => {
    if (/^\s*```/.test(line)) { inFence = !inFence; return line; }
    if (inFence) return line;
    return line.replace(INLINE_REWRITE_RE, (full, code, target, refLbl, mdLbl, mdHref, angUrl, angLbl, bareUrl) => {
      if (code !== undefined) return full;
      if (target !== undefined && refLbl !== undefined) {
        const label = String(refLbl).trim();
        if (!label) return full;
        if (opts.plainOnly) return label;
        const href = resolveLinkTarget(String(target), links);
        return href ? `[${escMd(label)}](${href})` : label;
      }
      if (mdLbl !== undefined && mdHref !== undefined) {
        const label = String(mdLbl).trim(), href = resolveSafeHref(String(mdHref));
        return !href ? (opts.plainOnly ? label : full) : opts.plainOnly ? label : `[${escMd(label)}](${href})`;
      }
      const url = angUrl ?? bareUrl;
      if (url !== undefined) {
        const href = resolveSafeHref(String(url)), label = angUrl !== undefined ? String(angLbl ?? "").trim() : href ? urlLabel(href) : "";
        return !href || !label ? (label || full) : opts.plainOnly ? label : `[${escMd(label)}](${href})`;
      }
      return full;
    });
  }).join("\n");
}

export function normalizeVisualBlock(block: PageBlock): PageBlock {
  const visual = nonEmptyText(block.visual), source = typeof block.source === "string" ? block.source : "", caption = block.caption;
  if (visual === "chart" || visual === "compare" || visual === "arch") {
    try {
      const p = JSON.parse(source) as Rec;
      if (p && typeof p === "object") {
        if (visual === "chart") return Array.isArray(p.data) ? { ...p, kind: "chart", caption: caption ?? p.caption } : { kind: "chart", spec: p, caption };
        if (visual === "compare" && Array.isArray(p.options)) return { kind: "compare", options: p.options, caption };
        if (visual === "arch") return { kind: "diagram", arch: p, caption };
      }
    } catch { return { kind: "code", language: "json", source, caption }; }
  }
  if (visual === "code" || visual.startsWith("code:")) return { kind: "code", language: visual.startsWith("code:") ? visual.slice(5) : "", source, caption };
  return visual === "mermaid" || visual === "dot" ? { kind: "diagram", format: visual, source, caption } : { kind: "code", language: visual, source, caption };
}

export function normalizeArchDoc(raw: unknown): ArchDoc | null {
  if (!isRecord(raw) || !Array.isArray(raw.nodes) || !raw.nodes.length) return null;
  const title = nonEmptyText(raw.title) || nonEmptyText(raw.name) || "Architecture diagram";
  const name = nonEmptyText(raw.name) || safeSlug(title, "arch");
  const normNodes = (list: unknown): Rec[] => asRecs(list).flatMap((n) => {
    const id = nonEmptyText(n.id);
    if (!id) return [];
    const hasStore = n.medium != null || Array.isArray(n.holds) || nonEmptyText(n.tag) !== "";
    const kind = ARCH_KINDS.has(nonEmptyText(n.kind)) ? nonEmptyText(n.kind) : hasStore ? "store" : "service";
    const isStore = ARCH_STORES.has(kind);
    const medium = isStore ? (ARCH_MEDIA.has(nonEmptyText(n.medium)) ? nonEmptyText(n.medium) : "disk") : undefined;
    const out: Rec = { ...n, id, kind, name: nonEmptyText(n.name) || id, role: nonEmptyText(n.role) || nonEmptyText(n.about) || (medium ?? nonEmptyText(n.name) ?? id) };
    if (isStore) out.medium = medium; else { delete out.medium; delete out.tag; delete out.holds; }
    if (Array.isArray(n.nodes) && n.nodes.length) out.nodes = normNodes(n.nodes); else delete out.nodes;
    return [out];
  });
  const nodes = normNodes(raw.nodes);
  if (!nodes.length) return null;
  const out: Rec = { ...raw, arch: 1, name, title, nodes };
  if (Array.isArray(raw.stories)) {
    const used = new Set<string>();
    out.stories = asRecs(raw.stories).flatMap((s, i) => {
      const label = nonEmptyText(s.label);
      if (!label || !Array.isArray(s.steps) || !s.steps.length) return [];
      let id = nonEmptyText(s.id) || safeSlug(label, `story-${i + 1}`);
      if (used.has(id)) id = `${id}-${i + 1}`.slice(0, 40);
      used.add(id);
      return [{ ...s, id, label }];
    });
  }
  return out as unknown as ArchDoc;
}

const normRec = (raw: unknown): string =>
  typeof raw === "string" ? raw.trim() : isRecord(raw) ? (nonEmptyText(raw.label) || nonEmptyText(raw.title) || nonEmptyText(raw.name)) : "";

function convertBlock(rawBlock: PageBlock, links: LinkMap | null, opts: { standalone?: boolean; onHoistGlance?: (g: Glance) => boolean } = {}): Block[] {
  const b = rawBlock.kind === "visual" ? { ...rawBlock, ...normalizeVisualBlock(rawBlock) } : rawBlock;
  const rw = (v: unknown) => rewriteLinksForCcPage(v, links);
  const standalone = Boolean(opts.standalone);
  const base: { id?: string; title?: string; tab?: string; text?: string; fold?: boolean; group?: string } = {};
  if (nonEmptyText(b.id)) base.id = nonEmptyText(b.id);
  if (nonEmptyText(b.title)) base.title = rewriteLinksForCcPage(b.title, links, { plainOnly: true });
  if (nonEmptyText(b.tab)) base.tab = nonEmptyText(b.tab);
  if (nonEmptyText(b.text)) base.text = rw(b.text);
  if (b.fold === true) base.fold = true;
  if (nonEmptyText(b.group)) base.group = nonEmptyText(b.group);
  const cap = nonEmptyText(b.caption) ? rw(b.caption) : undefined;

  switch (b.kind) {
    case "text": return base.text ? [{ ...base, kind: "text", text: base.text }] : [];
    case "callout": return base.text ? [{ ...base, kind: "callout", tone: normalizeTone(b.tone), text: base.text }] : [];
    case "risk": return base.text ? [{ ...base, kind: "risk", tone: b.tone === "bad" ? "bad" : "warn", text: base.text }] : [];
    case "story": {
      const beats: StoryBeat[] = asRecs(b.beats).flatMap((x) => { const label = nonEmptyText(x.label), text = rw(x.text); return label && text ? [{ label, text }] : []; });
      if (beats.length) return [{ ...base, kind: "story", beats }];
      const happened = rw(b.happened), matters = rw(b.matters);
      if (!happened && !matters) return [];
      const rulings = Array.isArray(b.rulings) ? b.rulings.map(rw).filter(Boolean) : [];
      return [{ ...base, kind: "story", happened, matters, ...(rulings.length ? { rulings } : {}) }];
    }
    case "table": {
      const t = normalizeTable(b.columns, b.rows);
      if (!t) return [];
      const columns = Array.from({ length: t.colCount }, (_, i) => rw(t.cols[i] ?? ""));
      const rows: TableRow[] = t.normRows.map((r) => {
        const cells: TableCell[] = r.cells.map((c) => (c.tone ? { text: rw(c.text), tone: c.tone } : rw(c.text)));
        return r.tone ? { cells, tone: r.tone } : cells;
      });
      const text = cap ? (base.text && !base.text.includes(cap) ? `${base.text} — ${cap}` : base.text || cap) : base.text;
      return [{ ...base, ...(text ? { text } : {}), kind: "table", columns, rows }];
    }
    case "options": {
      const recommended = normRec(b.recommended), reason = rw(b.reason);
      const options: DocOption[] = (Array.isArray(b.options) ? b.options : []).flatMap((o) => {
        if (typeof o === "string" && o.trim()) return [{ label: o.trim() }];
        if (!isRecord(o)) return [];
        const label = nonEmptyText(o.label) || nonEmptyText(o.title) || nonEmptyText(o.name);
        if (!label) return [];
        const detail = rw(o.detail), cost = rw(o.cost);
        return [{ label, ...(detail ? { detail } : {}), ...(cost ? { cost } : {}) }];
      });
      if (!options.length && !recommended && !reason) return [];
      const out: Block[] = [], recText = reason || (recommended && !options.some((o) => o.label === recommended) ? recommended : "");
      if (recText && !base.group && !base.fold) {
        out.push({ kind: "callout", tone: "info", title: recommended ? `Recommended: ${recommended}` : "Recommendation", text: recText });
      } else if (recText) {
        const idx = options.findIndex((o) => o.label === recommended);
        if (idx >= 0) options[idx] = { ...options[idx], detail: options[idx].detail ? `${options[idx].detail} — ${recText}` : recText };
        else base.text = base.text ? `${base.text} — ${recText}` : recText;
      }
      if (options.length) out.push({ ...base, kind: "options", options, ...(recommended ? { recommended } : {}) });
      return out;
    }
    case "compare": {
      const options: CompareOption[] = asRecs(b.options).map((o) => {
        const consequence = rw(o.consequence), points = Array.isArray(o.points) ? o.points.map(rw).filter(Boolean) : [];
        return {
          title: nonEmptyText(o.title) || nonEmptyText(o.name) || "Option",
          ...(consequence ? { consequence } : {}), ...(points.length ? { points } : {}),
          ...(typeof o.code === "string" && o.code.trim() ? { code: o.code, language: typeof o.language === "string" ? o.language : undefined } : {}),
          ...(o.recommended ? { recommended: true } : {}),
        };
      });
      if (!options.length) return [];
      const text = cap ? (base.text ? `${base.text} — ${cap}` : cap) : base.text;
      return [{ ...base, ...(text ? { text } : {}), kind: "compare", options }];
    }
    case "before_after": {
      if (b.before == null && b.after == null) return [];
      const side = (s: unknown): string | BeforeAfterImage => {
        if (typeof s === "string") return rw(s);
        if (!isRecord(s)) return "";
        if (standalone) {
          const bits = [nonEmptyText(s.label) && `**${nonEmptyText(s.label)}**`, rw(s.alt), rw(s.caption)].filter(Boolean);
          return bits.length ? bits.join("\n\n") : "Image available in the live dashboard.";
        }
        const src = resolveSafeImageSrc(s.src);
        return src ? { src, alt: typeof s.alt === "string" ? s.alt : "", ...(nonEmptyText(s.label) ? { label: nonEmptyText(s.label) } : {}), ...(nonEmptyText(s.caption) ? { caption: rw(s.caption) } : {}) } : "Unsupported image source.";
      };
      return [{ ...base, kind: "before_after", before: side(b.before), after: side(b.after), ...(cap ? { caption: cap } : {}) }];
    }
    case "status": {
      const items: StatusItem[] = asRecs(b.items).flatMap((it) => {
        const text = rw(it.text), label = nonEmptyText(it.label) ? rw(it.label) : undefined;
        return text || label ? [{ state: normStatusState(it.state), text: text || "", ...(label ? { label } : {}) }] : [];
      });
      if (items.length) return [{ ...base, kind: "status", items }];
      const st = rewriteLinksForCcPage(b.status, links, { plainOnly: true }), ch = rw(b.changed), nx = rw(b.next), why = rw(b.why);
      if (st || ch || nx) {
        const g: Glance = { tone: normalizeTone(b.tone, "info"), status: st, ...(ch ? { changed: ch } : {}), next: nx, ...(why ? { why } : {}) };
        if (!base.group && !base.fold && opts.onHoistGlance?.(g)) return [];
        const parts = [st && `**Status:** ${st}`, ch && `**What changed:** ${ch}`, nx && `**Next:** ${nx}${why ? ` — ${why}` : ""}`].filter(Boolean);
        return [{ ...base, kind: "callout", tone: g.tone, text: parts.join("\n\n") }];
      }
      return nonEmptyText(b.state) || base.text ? [{ ...base, kind: "status", state: normStatusState(b.state), text: base.text ?? "" }] : [];
    }
    case "links": {
      const items = asRecs(Array.isArray(b.items) ? b.items : b.links).flatMap((it) => {
        const href = !it.href && !it.url && typeof it.target === "string" ? resolveLinkTarget(it.target, links) : resolveSafeHref(it.href || it.url || "");
        const label = nonEmptyText(it.label) || nonEmptyText(it.title) || (href ? urlLabel(href) : "");
        if (!label) return [];
        const note = rw(it.note ?? it.description);
        return [`- ${href ? `[${escMd(label)}](${href})` : label}${note ? ` — ${note}` : ""}`];
      });
      return items.length ? [{ ...base, kind: "text", text: items.join("\n") }] : [];
    }
    case "diagram": {
      if (isRecord(b.arch)) {
        const arch = normalizeArchDoc(b.arch);
        return [arch ? { ...base, kind: "diagram", arch, ...(cap ? { caption: cap } : {}) } : { ...base, kind: "code", language: "json", source: JSON.stringify(b.arch, null, 2), ...(cap ? { caption: cap } : {}) }];
      }
      const source = typeof b.source === "string" ? b.source : "";
      return source.trim() ? [{ ...base, kind: "diagram", format: b.format === "dot" ? "dot" : "mermaid", source, ...(cap ? { caption: cap } : {}) }] : [];
    }
    case "chart": {
      const data = Array.isArray(b.data) ? asRecs(b.data).map((d) => ({ x: typeof d.x === "number" ? d.x : String(d.x ?? ""), y: Number(d.y) || 0, ...(d.series != null ? { series: String(d.series) } : {}) })) : undefined;
      const spec = isRecord(b.spec) ? b.spec : undefined;
      if (!data?.length && !spec) return [];
      return [{ ...base, kind: "chart", ...(data?.length ? { chartType: b.chartType === "line" || b.chartType === "area" ? b.chartType : "bar", data } : { spec }), ...(typeof b.xLabel === "string" ? { xLabel: b.xLabel } : {}), ...(typeof b.yLabel === "string" ? { yLabel: b.yLabel } : {}), ...(cap ? { caption: cap } : {}) }];
    }
    case "code": return [{ ...base, kind: "code", source: typeof b.source === "string" ? b.source : "", ...(typeof b.language === "string" ? { language: b.language } : {}), ...(cap ? { caption: cap } : {}) }];
    case "image": {
      if (standalone) {
        const bits = [base.text, rw(b.alt), cap].filter((v, i, a): v is string => Boolean(v) && a.indexOf(v) === i);
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || "Image", text: bits.join("\n\n") || "Image available in the live dashboard." }];
      }
      const src = resolveSafeImageSrc(b.src);
      return [src ? { ...base, kind: "image", src, alt: typeof b.alt === "string" ? b.alt : "", ...(cap ? { caption: cap } : {}) } : { ...base, kind: "text", text: "Unsupported image source." }];
    }
    case "video": {
      if (standalone) {
        const chapters = asRecs(b.chapters).map((c) => nonEmptyText(c.label)).filter(Boolean);
        const bits = [base.text, rw(b.alt), cap, chapters.length ? `Chapters: ${chapters.join(", ")}` : ""].filter((v, i, a): v is string => Boolean(v) && a.indexOf(v) === i);
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || "Video", text: bits.join("\n\n") || "Video available in the live dashboard." }];
      }
      const src = resolveSafeImageSrc(b.src) || (typeof b.src === "string" && b.src.startsWith("/") ? b.src : null);
      if (!src) return [{ ...base, kind: "text", text: "Unsupported video source." }];
      const poster = b.poster ? resolveSafeImageSrc(b.poster) ?? undefined : undefined;
      return [{ ...base, kind: "video", src, ...(poster ? { poster } : {}), ...(typeof b.alt === "string" ? { alt: b.alt } : {}), ...(cap ? { caption: cap } : {}), ...(Array.isArray(b.chapters) ? { chapters: b.chapters } : {}) }];
    }
    case "change": {
      const cid = nonEmptyText(b.change) || nonEmptyText(b.key), det = isRecord(b.change_detail) ? b.change_detail : null;
      const rawSec = isRecord(det?.sections) ? det!.sections : isRecord(b.sections) ? (b.sections as Rec) : null;
      const desc = rw(rawSec?.description ?? det?.body ?? rawSec?.body), sections: PrSections = {};
      if (desc) sections.body = desc;
      if (rawSec) for (const [k] of CHANGE_SECTIONS) { const v = rw(rawSec[k]); if (v && (!desc || !desc.toLowerCase().includes(v.toLowerCase()))) sections[k] = v; }
      const checks: Record<string, string> = {}, rawChecks = isRecord(det?.checks) ? det!.checks : isRecord(b.checks) ? (b.checks as Rec) : null;
      if (rawChecks) for (const [k, v] of Object.entries(rawChecks)) if (nonEmptyText(k) && typeof v === "string" && v.trim()) checks[k] = v.trim();
      const files = (Array.isArray(det?.files) ? det!.files : Array.isArray(b.files) ? (b.files as unknown[]) : []).map(nonEmptyText).filter(Boolean);
      const safeUrl = resolveSafeHref(det?.url ?? b.url), rec = normRec(det?.recommended ?? b.recommended), reason = rw(det?.reason ?? b.reason);
      const baseRef = nonEmptyText(det?.base ?? b.base), branchRef = nonEmptyText(det?.branch ?? b.branch);
      const hasRichPr = Boolean(det || Object.keys(sections).length || Object.keys(checks).length || files.length || safeUrl || baseRef || branchRef || nonEmptyText(b.headline) || isRecord(b.lead));
      if (!hasRichPr) {
        if (!cid && !base.title && !base.text) return [];
        const bits = [cid && cid !== base.title ? `Change \`${cid}\`` : "", base.text || (b.change_detail === null ? "Change details unavailable." : "")].filter(Boolean);
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || cid || "Change", text: bits.join("\n\n") || `Change \`${cid}\`` }];
      }
      if (base.text && !sections.summary && (!desc || !desc.toLowerCase().includes(base.text.toLowerCase()))) sections.summary = base.text;
      const out: Block[] = [];
      if (rec || reason) out.push({ kind: "callout", tone: "info", title: rec ? `Recommended: ${rec}` : "Recommendation", text: reason || rec });
      out.push({
        ...base, kind: "change", key: cid || undefined, title: nonEmptyText(rawSec?.title) || nonEmptyText(det?.title) || base.title || cid || "Change",
        ...(baseRef ? { base: baseRef } : {}), ...(branchRef ? { branch: branchRef } : {}),
        ...(safeUrl ? { url: safeUrl } : {}), ...(Object.keys(checks).length ? { checks } : {}),
        ...(files.length ? { files } : {}), ...(Object.keys(sections).length ? { sections } : {}),
      });
      return out;
    }
    case "custom": {
      if (standalone) {
        const text = base.text || "Interactive preview is available in the live dashboard.";
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || "Interactive preview", text }];
      }
      const copy = { ...b } as Rec;
      delete copy.scope; delete copy.card;
      return [{ ...(copy as unknown as Block), ...base }];
    }
    case "tasks": case "progress": case "path": case "timeline": case "diff": case "run": {
      const copy = { ...b } as Rec;
      delete copy.scope; delete copy.card;
      return [{ ...(copy as unknown as Block), ...base }];
    }
    default: return [];
  }
}

export interface CcPageDocInput {
  id?: string | null; title?: string | null; story?: string | null;
  glance?: DecisionGlance | null; page_blocks?: readonly PageBlock[] | null; links?: LinkMap | null;
}

export function toCcPageDoc(input: CcPageDocInput, opts: { standalone?: boolean } = {}): PageDoc {
  const links = isRecord(input.links) ? (input.links as LinkMap) : null;
  const title = nonEmptyText(input.title) || nonEmptyText(input.id) || "Page";
  const summary = rewriteLinksForCcPage(input.story, links) || undefined;
  let glance: Glance | undefined;
  if (isRecord(input.glance)) {
    const status = rewriteLinksForCcPage(input.glance.status, links, { plainOnly: true });
    const changed = rewriteLinksForCcPage(input.glance.changed, links), next = rewriteLinksForCcPage(input.glance.next, links);
    const why = rewriteLinksForCcPage((input.glance as Rec).why, links);
    if (status || changed || next || why) glance = { tone: normalizeTone(input.glance.tone, "info"), status, ...(changed ? { changed } : {}), next, ...(why ? { why } : {}) };
  }
  const blocks: Block[] = [];
  for (const raw of Array.isArray(input.page_blocks) ? input.page_blocks : []) {
    if (raw && typeof raw === "object" && typeof raw.kind === "string") {
      blocks.push(...convertBlock(raw, links, { standalone: opts.standalone, onHoistGlance: (g) => (glance ? false : ((glance = g), true)) }));
    }
  }
  return { title, ...(summary ? { summary } : {}), ...(glance ? { glance } : {}), blocks };
}

/* ---------- Mermaid flowchart / DOT SVG visualRenderer for <cc-page> ---------- */

const cleanFlowLabel = (raw: string) => {
  let t = raw.trim();
  if (t.length >= 2 && ((t[0] === '"' && t.endsWith('"')) || (t[0] === "'" && t.endsWith("'")))) t = t.slice(1, -1).replace(/\\(["'])/g, "$1");
  if (t.length >= 2 && t[0] === "`" && t.endsWith("`")) t = t.slice(1, -1);
  return t.replace(/<br\s*\/?>|\\n/gi, "\n").replace(/#quot;/gi, '"').replace(/#amp;/gi, "&").replace(/#lt;/gi, "<").replace(/#gt;/gi, ">").replace(/#39;/gi, "'").trim();
};

function splitFlowLine(line: string): string[] {
  let inQ = false, depth = 0, start = 0;
  const out: string[] = [];
  for (let i = 0; i < line.length; i += 1) {
    const c = line[i];
    if (c === '"' && line[i - 1] !== "\\") inQ = !inQ;
    else if (!inQ) {
      if (c === "%" && line[i + 1] === "%") { line = line.slice(0, i); break; }
      if (c === "[" || c === "(" || c === "{") depth += 1;
      else if ((c === "]" || c === ")" || c === "}") && depth > 0) depth -= 1;
      else if (c === ";" && depth === 0) { const p = line.slice(start, i).trim(); if (p) out.push(p); start = i + 1; }
    }
  }
  const tail = line.slice(start).trim();
  if (tail) out.push(tail);
  return out;
}

function readFlowNode(s: string, at: number) {
  let i = at;
  while (i < s.length && /\s/.test(s[i])) i += 1;
  if (i >= s.length || !/[A-Za-z0-9_]/.test(s[i])) return null;
  const id0 = i;
  while (i < s.length && (/[A-Za-z0-9_]/.test(s[i]) || (((s[i] === "-" && s[i - 1] !== "-") || s[i] === ".") && i + 1 < s.length && /[A-Za-z0-9_]/.test(s[i + 1])))) i += 1;
  const id = s.slice(id0, i);
  let label = "", shape: GraphNode["shape"];
  for (const [open, closes, sh] of FLOW_SHAPES) {
    if (!s.startsWith(open, i)) continue;
    let j = i + open.length, inQ = false, depth = 0;
    const nest = open.length === 1 && open !== ">" ? open : "";
    for (; j < s.length; j += 1) {
      if (s[j] === '"' && s[j - 1] !== "\\") { inQ = !inQ; continue; }
      if (inQ) continue;
      if (depth === 0) { const hit = closes.find((c) => s.startsWith(c, j)); if (hit) { label = cleanFlowLabel(s.slice(i + open.length, j)); shape = sh; i = j + hit.length; break; } }
      if (nest && s[j] === nest) depth += 1; else if (nest && s[j] === closes[0] && depth > 0) depth -= 1;
    }
    break;
  }
  const cls = s.slice(i).match(/^:::[A-Za-z0-9_-]+/);
  if (cls) i += cls[0].length;
  return { id, label, shape, next: i };
}

function readFlowNodes(s: string, at: number) {
  const first = readFlowNode(s, at);
  if (!first) return null;
  const list = [first];
  let pos = first.next;
  for (let amp: RegExpMatchArray | null; (amp = s.slice(pos).match(/^\s*&\s*/)); ) {
    const nxt = readFlowNode(s, pos + amp[0].length);
    if (!nxt) break;
    list.push(nxt); pos = nxt.next;
  }
  return { list, next: pos };
}

function wrapFlowLines(raw: string, max = 22): string[] {
  const out: string[] = [];
  for (const part of raw.split("\n")) {
    const t = part.trim();
    if (!t) continue;
    let cur = "";
    for (const word of t.split(/\s+/)) {
      if (cur && cur.length + 1 + word.length <= max) { cur = `${cur} ${word}`; continue; }
      if (cur) { out.push(cur); cur = ""; }
      for (let i = 0; i < word.length; i += max) { const c = word.slice(i, i + max); if (i + max < word.length) out.push(c); else cur = c; }
    }
    if (cur) out.push(cur);
  }
  return out;
}

function readFlowArrow(s: string, at: number) {
  let i = at;
  while (i < s.length && /\s/.test(s[i])) i += 1;
  const t = s.slice(i);
  const dot = t.match(/^-\.\s+([\s\S]+?)\s+\.(->|-)/) ?? t.match(/^-\.([^.\n]+?)\.(->|-)/);
  if (dot) return { label: cleanFlowLabel(dot[1]), dashed: true, thick: false, directed: dot[2] === "->", bidir: false, invisible: false, next: i + dot[0].length };
  const thick = t.match(/^==\s+([\s\S]+?)\s+==+(>|=)/);
  if (thick) return { label: cleanFlowLabel(thick[1]), dashed: false, thick: true, directed: thick[2] === ">", bidir: false, invisible: false, next: i + thick[0].length };
  const solid = t.match(/^--\s+([\s\S]+?)\s+--+(>|-)/);
  if (solid) return { label: cleanFlowLabel(solid[1]), dashed: false, thick: false, directed: solid[2] === ">", bidir: false, invisible: false, next: i + solid[0].length };
  const opM = t.match(/^(<--+>|<-+\.+->|<==+>|o--+o|x--+x|-\.+->|--+>|==+>|-\.-|--+[ox]|---+|===+|~~~+)/);
  if (!opM) return null;
  let next = i + opM[1].length, label = "", p = next;
  while (p < s.length && /\s/.test(s[p])) p += 1;
  if (s[p] === "|") {
    let j = p + 1, inQ = false;
    while (j < s.length && (inQ || s[j] !== "|")) { if (s[j] === '"' && s[j - 1] !== "\\") inQ = !inQ; j += 1; }
    if (s[j] === "|") { label = cleanFlowLabel(s.slice(p + 1, j)); next = j + 1; }
  }
  const op = opM[1], invisible = op.startsWith("~"), bidir = !invisible && /^[<ox]/.test(op);
  return { label: invisible ? "" : label, dashed: op.includes("."), thick: op.includes("="), directed: !invisible && (op.endsWith(">") || bidir), bidir, invisible, next };
}

export function parseFlowDiagram(format: "mermaid" | "dot", source: string): ParsedFlow | null {
  const nodes = new Map<string, GraphNode>(), edges: GraphEdge[] = [];
  let direction: FlowDir = "LR";
  const addNode = (t: Map<string, GraphNode>, id: string, lbl: string, shape?: GraphNode["shape"], group?: string) => {
    const cid = id.trim(), cl = lbl.trim();
    if (!cid) return;
    const prev = t.get(cid);
    if (!prev) t.set(cid, { id: cid, label: cl || cid, shape, group });
    else { if (cl && prev.label === cid) prev.label = cl; if (shape && !prev.shape) prev.shape = shape; if (group && !prev.group) prev.group = group; }
  };
  const lines = String(source ?? "").replace(/\r/g, "").split("\n");
  if (format === "dot") {
    for (const raw of lines) {
      const line = raw.trim().replace(/;$/, "");
      if (!line || line.startsWith("//") || /^(?:di)?graph\b|\{|\}/i.test(line)) continue;
      const em = line.match(/^([A-Za-z0-9_.-]+)\s*->\s*([A-Za-z0-9_.-]+)(?:\s*\[([^\]]*)\])?/);
      if (em) { const at = em[3] || ""; addNode(nodes, em[1], ""); addNode(nodes, em[2], ""); edges.push({ from: em[1], to: em[2], label: at.match(/label\s*=\s*"([^"]*)"/)?.[1] || "", dashed: /style\s*=\s*"?dashed"?/i.test(at) }); continue; }
      const nm = line.match(/^([A-Za-z0-9_.-]+)\s*\[([^\]]*)\]/);
      if (nm) addNode(nodes, nm[1], nm[2].match(/label\s*=\s*"([^"]*)"/)?.[1] || "");
    }
    return nodes.size && edges.length ? { direction, nodes: Array.from(nodes.values()), edges, groups: null } : null;
  }
  type Sub = { id: string; title: string; parentId?: string; nodes: Map<string, GraphNode>; edges: GraphEdge[]; depth: number };
  const stmts = lines.flatMap(splitFlowLine), declaredSubs = new Set<string>();
  for (const stmt of stmts) {
    const sm = stmt.match(/^subgraph\s+(.+)$/i);
    if (!sm) continue;
    const bm = sm[1].trim().match(/^([A-Za-z0-9_.-]+)\s*\[(.+)\]$/), ref = bm ? bm[1] : cleanFlowLabel(sm[1]);
    if (bm || /^[A-Za-z0-9_.-]+$/.test(ref)) declaredSubs.add(ref);
  }
  const allSubs: Sub[] = [], stack: Sub[] = [], subByRef = new Map<string, Sub>(), subOrder: Array<{ from: string; to: string }> = [];
  let hasUngrouped = false, sawHead = false, hasNested = false;
  for (const stmt of stmts) {
    if (!sawHead) {
      if (NON_FLOW_RE.test(stmt)) return null;
      const hm = stmt.match(/^(?:flowchart|graph)(?:\s+(LR|RL|TD|TB|BT))?$/i);
      sawHead = true;
      if (hm) { const d = (hm[1] || "LR").toUpperCase(); direction = d === "TB" ? "TD" : (d as FlowDir); continue; }
    }
    const sm = stmt.match(/^subgraph\s+(.+)$/i);
    if (sm) {
      const bm = sm[1].trim().match(/^([A-Za-z0-9_.-]+)\s*\[(.+)\]$/), parent = stack[stack.length - 1];
      if (parent) hasNested = true;
      const title = bm ? cleanFlowLabel(bm[2]) : cleanFlowLabel(sm[1]), id = bm ? bm[1] : `sub-${allSubs.length + 1}`;
      const rec: Sub = { id, title: title || id, parentId: parent?.id, nodes: new Map(), edges: [], depth: stack.length };
      allSubs.push(rec); stack.push(rec); subByRef.set(id, rec);
      if (!bm && /^[A-Za-z0-9_.-]+$/.test(title)) subByRef.set(title, rec);
      continue;
    }
    if (/^end$/i.test(stmt)) { if (stack.length) stack.pop(); continue; }
    if (FLOW_DIRECTIVE_RE.test(stmt)) continue;
    const cur = stack[stack.length - 1], top = stack[0];
    const reg = (tok: { id: string; label: string; shape?: GraphNode["shape"] }) => {
      addNode(nodes, tok.id, tok.label, tok.shape, cur?.id);
      for (const s of stack) addNode(s.nodes, tok.id, tok.label, tok.shape, cur?.id);
      if (!top && !nodes.get(tok.id)?.group) hasUngrouped = true;
    };
    const lhs0 = readFlowNodes(stmt, 0);
    if (!lhs0) continue;
    let pos = lhs0.next;
    while (pos < stmt.length && /\s/.test(stmt[pos])) pos += 1;
    if (pos >= stmt.length) { lhs0.list.forEach(reg); continue; }
    let lhs = lhs0.list, ok = true;
    const pNodes = [...lhs], pEdges: GraphEdge[] = [];
    while (pos < stmt.length) {
      const arr = readFlowArrow(stmt, pos), rhs = arr ? readFlowNodes(stmt, arr.next) : null;
      if (!arr || !rhs) { ok = false; break; }
      for (const a of lhs) for (const b of rhs.list) pEdges.push({ from: a.id, to: b.id, label: arr.label, dashed: arr.dashed, thick: arr.thick, directed: arr.directed, bidir: arr.bidir, invisible: arr.invisible });
      pNodes.push(...rhs.list); lhs = rhs.list; pos = rhs.next;
      while (pos < stmt.length && /\s/.test(stmt[pos])) pos += 1;
    }
    if (!ok || !pEdges.length) continue;
    const isSubRef = (tok: { id: string; label: string; shape?: GraphNode["shape"] }) => !tok.label && !tok.shape && !nodes.has(tok.id) && declaredSubs.has(tok.id);
    for (const tok of pNodes) if (!isSubRef(tok)) reg(tok);
    for (const e of pEdges) {
      if ((!nodes.has(e.from) && declaredSubs.has(e.from)) || (!nodes.has(e.to) && declaredSubs.has(e.to))) { if (e.invisible) subOrder.push({ from: e.from, to: e.to }); continue; }
      edges.push(e); if (top) top.edges.push(e); else hasUngrouped = true;
    }
  }
  const hasSubOrder = subOrder.some((o) => (nodes.has(o.from) || (subByRef.get(o.from)?.nodes.size ?? 0) > 0) && (nodes.has(o.to) || (subByRef.get(o.to)?.nodes.size ?? 0) > 0));
  if (!nodes.size || (!edges.length && !hasSubOrder)) return null;
  const topSubs = allSubs.filter((g) => g.depth === 0);
  const cross = edges.some((e) => { const ga = nodes.get(e.from)?.group, gb = nodes.get(e.to)?.group; return ga && gb && ga !== gb; });
  const validGroups = !hasUngrouped && !hasNested && !cross && topSubs.length >= 2 && topSubs.every((g) => g.title && g.nodes.size > 0 && (g.edges.length > 0 || hasSubOrder))
    ? topSubs.map((g) => ({ title: g.title, nodes: Array.from(g.nodes.values()), edges: g.edges })) : null;
  if (!validGroups && subOrder.length) {
    for (const o of subOrder) {
      const fromIds = nodes.has(o.from) ? [o.from] : Array.from(subByRef.get(o.from)?.nodes.keys() ?? []);
      const toSub = !nodes.has(o.to) ? subByRef.get(o.to) : undefined;
      let toIds = nodes.has(o.to) ? [o.to] : [];
      if (toSub) {
        const inner = new Set(toSub.nodes.keys()), entered = new Set(edges.filter((e) => inner.has(e.from) && inner.has(e.to)).map((e) => e.to));
        const roots = Array.from(inner).filter((id) => !entered.has(id));
        toIds = roots.length ? roots : Array.from(inner);
      }
      for (const f of fromIds) for (const t of toIds) if (f !== t) edges.push({ from: f, to: t, label: "", dashed: false, directed: false, invisible: true });
    }
  }
  const inlineGroups = !validGroups && allSubs.some((g) => g.nodes.size > 0) ? allSubs.map((g) => ({ id: g.id, label: g.title, parentId: g.parentId })) : undefined;
  return { direction, nodes: Array.from(nodes.values()), edges, groups: validGroups, inlineGroups };
}

let svgSeq = 0;
const escXml = (s: string) => s.replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]!);

function layoutGraphMarkup(nodes: GraphNode[], edges: GraphEdge[], direction: FlowDir, groups: readonly GraphGroup[] | undefined, markerId: string, startId: string) {
  const vertical = direction === "TD" || direction === "BT", reverse = direction === "RL" || direction === "BT";
  const idSet = new Set(nodes.map((n) => n.id)), inDeg = new Map(nodes.map((n) => [n.id, 0])), adj = new Map<string, string[]>(nodes.map((n) => [n.id, []]));
  for (const e of edges) if (idSet.has(e.from) && idSet.has(e.to)) { adj.get(e.from)!.push(e.to); inDeg.set(e.to, (inDeg.get(e.to) || 0) + 1); }
  const layer = new Map<string, number>(), queue = nodes.filter((n) => !inDeg.get(n.id)).map((n) => n.id);
  if (!queue.length && nodes.length) queue.push(nodes[0].id);
  queue.forEach((id) => layer.set(id, 0));
  while (queue.length) {
    const cur = queue.shift()!, nxtL = (layer.get(cur) || 0) + 1;
    for (const nxt of adj.get(cur) || []) if (!layer.has(nxt) || (layer.get(nxt)! < nxtL && nxtL < nodes.length)) { layer.set(nxt, nxtL); queue.push(nxt); }
  }
  const gIdx = new Map((groups ?? []).map((g, i) => [g.id, i])), buckets = new Map<number, GraphNode[]>();
  for (const n of nodes) { const c = layer.get(n.id) ?? 0; buckets.set(c, [...(buckets.get(c) ?? []), n]); }
  const keys = Array.from(buckets.keys()).sort((a, b) => (reverse ? b - a : a - b));
  for (const k of keys) buckets.get(k)!.sort((a, b) => (gIdx.get(a.group ?? "") ?? 999) - (gIdx.get(b.group ?? "") ?? 999));

  const meta = new Map<string, { w: number; h: number; lines: string[] }>();
  for (const n of nodes) {
    const ls = wrapFlowLines(String(n.label || n.id)), lines = ls.length ? ls : wrapFlowLines(n.id);
    if (!lines.length) lines.push(n.id);
    meta.set(n.id, { w: Math.max(152, Math.min(224, Math.ceil(Math.max(...lines.map((l) => l.length)) * 8 + 28))), h: Math.max(54, 24 + lines.length * 17 + (n.shape === "diamond" ? 12 : 0)), lines });
  }
  const hasGroups = Boolean(groups?.length && nodes.some((n) => n.group && gIdx.has(n.group)));
  const gapMain = vertical ? 54 : 84, gapCross = 26, gGap = 22, padX = hasGroups ? 34 : 18, padTop = hasGroups ? 44 : 18;
  const pos = new Map<string, { x: number; y: number; w: number; h: number }>();
  const stepGap = (list: GraphNode[], i: number) => gapCross + (list[i - 1].group !== list[i].group && (list[i - 1].group || list[i].group) ? gGap : 0);
  const crossSpans = keys.map((k) => buckets.get(k)!.reduce((a, n, i) => a + (vertical ? meta.get(n.id)!.w : meta.get(n.id)!.h) + (i > 0 ? stepGap(buckets.get(k)!, i) : 0), 0));
  const maxCross = Math.max(vertical ? 152 : 54, ...crossSpans);
  let mainPos = vertical ? padTop : padX;
  keys.forEach((k, li) => {
    const list = buckets.get(k)!, mSize = Math.max(...list.map((n) => (vertical ? meta.get(n.id)!.h : meta.get(n.id)!.w)));
    let cPos = (vertical ? padX : padTop) + (maxCross - crossSpans[li]) / 2;
    list.forEach((n, ci) => {
      if (ci > 0) cPos += stepGap(list, ci);
      const m = meta.get(n.id)!;
      pos.set(n.id, vertical ? { x: cPos, y: mainPos + (mSize - m.h) / 2, w: m.w, h: m.h } : { x: mainPos + (mSize - m.w) / 2, y: cPos, w: m.w, h: m.h });
      cPos += vertical ? m.w : m.h;
    });
    mainPos += mSize + gapMain;
  });

  const gBoxes: Array<{ g: GraphGroup; x: number; y: number; w: number; h: number }> = [];
  if (hasGroups && groups) {
    const byId = new Map<string, { x: number; y: number; w: number; h: number }>();
    for (const g of [...groups].reverse()) {
      let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
      for (const n of nodes) if (n.group === g.id) { const p = pos.get(n.id)!; x0 = Math.min(x0, p.x); y0 = Math.min(y0, p.y); x1 = Math.max(x1, p.x + p.w); y1 = Math.max(y1, p.y + p.h); }
      for (const cg of groups) if (cg.parentId === g.id && byId.has(cg.id)) { const b = byId.get(cg.id)!; x0 = Math.min(x0, b.x); y0 = Math.min(y0, b.y); x1 = Math.max(x1, b.x + b.w); y1 = Math.max(y1, b.y + b.h); }
      if (x0 < Infinity) { const b = { x: x0 - 14, y: y0 - 26, w: Math.max(x1 - x0 + 28, g.label.length * 7.4 + 24), h: y1 - y0 + 40 }; byId.set(g.id, b); gBoxes.unshift({ g, ...b }); }
    }
  }
  const allRects = [...pos.values(), ...gBoxes];
  const shiftX = Math.max(0, 18 - Math.min(18, ...allRects.map((r) => r.x))), shiftY = Math.max(0, 18 - Math.min(18, ...allRects.map((r) => r.y)));
  const width = Math.max(200, Math.ceil(Math.max(0, ...allRects.map((r) => r.x + r.w)) + shiftX + 18));
  const height = Math.max(90, Math.ceil(Math.max(0, ...allRects.map((r) => r.y + r.h)) + shiftY + 18));

  const parts: string[] = gBoxes.map(({ g, x, y, w, h }) =>
    `<g data-group-id="${escXml(g.id)}"><rect x="${x}" y="${y}" width="${w}" height="${h}" rx="12" fill="var(--cc-panel,#f3f5f1)" fill-opacity="0.7" stroke="var(--cc-line,#dfe4de)" stroke-width="1.3"/><text x="${x + 12}" y="${y + 17}" font-size="12" font-weight="600" fill="var(--cc-muted,#66706a)">${escXml(g.label)}</text></g>`,
  );
  for (const e of edges) {
    if (e.invisible) continue;
    const a = pos.get(e.from), b = pos.get(e.to);
    if (!a || !b) continue;
    let d: string, lx: number, ly: number;
    if (e.from === e.to) { d = `M ${a.x + a.w / 2} ${a.y} C ${a.x + a.w / 2 - 22} ${a.y - 26}, ${a.x + a.w / 2 + 22} ${a.y - 26}, ${a.x + a.w / 2 + 6} ${a.y}`; lx = a.x + a.w / 2; ly = a.y - 18; }
    else if (!vertical) { const fwd = b.x >= a.x, x1 = fwd ? a.x + a.w : a.x, y1 = a.y + a.h / 2, x2 = fwd ? b.x : b.x + b.w, y2 = b.y + b.h / 2, mx = (x1 + x2) / 2; d = `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`; lx = mx; ly = (y1 + y2) / 2 - 6; }
    else { const down = b.y >= a.y, x1 = a.x + a.w / 2, y1 = down ? a.y + a.h : a.y, x2 = b.x + b.w / 2, y2 = down ? b.y : b.y + b.h, my = (y1 + y2) / 2; d = `M ${x1} ${y1} C ${x1} ${my}, ${x2} ${my}, ${x2} ${y2}`; lx = (x1 + x2) / 2; ly = my - 4; }
    const lbl = trunc(e.label.replace(/\n+/g, " "), 26), pillW = Math.max(32, lbl.length * 6.8 + 12);
    parts.push(`<g class="cc-flow-edge" data-from="${escXml(e.from)}" data-to="${escXml(e.to)}"><path d="${d}" fill="none" stroke="var(--cc-muted,#66706a)" stroke-width="${e.thick ? 2.5 : 1.6}"${e.dashed ? ' stroke-dasharray="5 4"' : ""}${e.directed !== false ? ` marker-end="url(#${markerId})"` : ""}${e.bidir ? ` marker-start="url(#${startId})"` : ""}/>${lbl ? `<rect x="${lx - pillW / 2}" y="${ly - 10}" width="${pillW}" height="16" rx="4" fill="var(--cc-paper,#fff)"/><text x="${lx}" y="${ly + 2}" text-anchor="middle" font-size="11" fill="var(--cc-muted,#66706a)">${escXml(lbl)}</text>` : ""}</g>`);
  }
  for (const n of nodes) {
    const p = pos.get(n.id), m = meta.get(n.id);
    if (!p || !m) continue;
    const cx = p.x + p.w / 2, y0 = p.y + (p.h - m.lines.length * 17) / 2 + 13;
    const shape = n.shape === "diamond"
      ? `<polygon points="${cx},${p.y} ${p.x + p.w},${p.y + p.h / 2} ${cx},${p.y + p.h} ${p.x},${p.y + p.h / 2}" fill="var(--cc-paper,#fff)" stroke="var(--cc-line,#dfe4de)" stroke-width="1.5"/>`
      : `<rect x="${p.x}" y="${p.y}" width="${p.w}" height="${p.h}" rx="${n.shape === "pill" ? p.h / 2 : 10}" fill="var(--cc-paper,#fff)" stroke="var(--cc-line,#dfe4de)" stroke-width="1.5"/>${n.shape === "cylinder" ? `<ellipse cx="${cx}" cy="${p.y + 7}" rx="${p.w / 2 - 2}" ry="5" fill="var(--cc-panel,#f3f5f1)" stroke="var(--cc-line,#dfe4de)" stroke-width="1.2"/>` : ""}`;
    parts.push(`<g data-node-id="${escXml(n.id)}">${shape}<text x="${cx}" y="${y0}" text-anchor="middle" font-size="13.5" font-weight="600" fill="var(--cc-ink,#1d2420)">${m.lines.map((ln, li) => `<tspan x="${cx}" dy="${li === 0 ? 0 : 17}">${escXml(ln)}</tspan>`).join("")}</text></g>`);
  }
  return { width, height, inner: `<g${shiftX || shiftY ? ` transform="translate(${shiftX},${shiftY})"` : ""}>${parts.join("")}</g>` };
}

export function buildFlowSvgMarkup(format: "mermaid" | "dot", source: string): string | null {
  const parsed = parseFlowDiagram(format, source);
  if (!parsed) return null;
  const uid = ++svgSeq, markerId = `cc-arr-${uid}`, startId = `cc-arrs-${uid}`;
  const defs = `<defs><marker id="${markerId}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="var(--cc-muted,#66706a)"/></marker><marker id="${startId}" viewBox="0 0 10 10" refX="2" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 10 1 L 0 5 L 10 9 z" fill="var(--cc-muted,#66706a)"/></marker></defs>`;
  if (parsed.groups) {
    const panels = parsed.groups.map((g) => ({ title: g.title, ...layoutGraphMarkup(g.nodes, g.edges, parsed.direction, undefined, markerId, startId) }));
    const width = Math.max(...panels.map((p) => p.width));
    let y = 0;
    const rows = panels.map((p) => {
      const box = `<g class="cc-flow-group" transform="translate(0,${y})"><text class="cc-flow-group-title" x="14" y="18" font-size="13" font-weight="600" fill="var(--cc-ink,#1d2420)">${escXml(p.title)}</text><g transform="translate(0,24)">${p.inner}</g></g>`;
      y += p.height + 34;
      return box;
    });
    return `<svg xmlns="${SVG_NS}" class="cc-flow-svg" width="${width}" height="${Math.max(100, y - 10)}" viewBox="0 0 ${width} ${Math.max(100, y - 10)}" role="img" aria-label="${escXml(panels.map((p) => p.title).join(" / "))}">${defs}${rows.join("")}</svg>`;
  }
  const laid = layoutGraphMarkup(parsed.nodes, parsed.edges, parsed.direction, parsed.inlineGroups, markerId, startId);
  return `<svg xmlns="${SVG_NS}" class="cc-flow-svg" width="${laid.width}" height="${laid.height}" viewBox="0 0 ${laid.width} ${laid.height}" role="img" aria-label="${format} diagram">${defs}${laid.inner}</svg>`;
}

export const renderFlowVisual: VisualRenderer = (host, kind, source) => {
  if (kind !== "mermaid" && kind !== "dot") return false;
  const markup = buildFlowSvgMarkup(kind, source);
  if (!markup || typeof DOMParser === "undefined") return false;
  const svg = new DOMParser().parseFromString(markup, "image/svg+xml").documentElement;
  if (!svg || svg.tagName.toLowerCase() !== "svg") return false;
  const caption = host.querySelector(":scope > figcaption");
  for (const child of Array.from(host.childNodes)) if (child !== caption) child.remove();
  const imported = host.ownerDocument.importNode(svg, true);
  if (caption) host.insertBefore(imported, caption);
  else host.appendChild(imported);
  return true;
};

/* ---------- Lazy browser-only <cc-page> registration, deferred mount & React host ---------- */

let ccPageReady: Promise<void> | null = null;
export function ensureCcPageDefined(): Promise<void> {
  if (typeof HTMLElement === "undefined" || typeof customElements === "undefined") return Promise.resolve();
  if (customElements.get("cc-page")) return Promise.resolve();
  return (ccPageReady ??= import("cc-ui").then((mod) => { mod.defineCcPage?.(); }));
}

export function scheduleAfterPaint(task: () => void): () => void {
  let cancelled = false, rafId = 0, timerId: ReturnType<typeof setTimeout> | null = null;
  const run = () => { if (!cancelled) task(); };
  const afterRaf = () => { rafId = 0; if (!cancelled) timerId = setTimeout(() => { timerId = null; run(); }, 0); };
  if (typeof requestAnimationFrame === "function") rafId = requestAnimationFrame(afterRaf);
  else timerId = setTimeout(() => { timerId = null; run(); }, 0);
  return () => {
    cancelled = true;
    if (rafId && typeof cancelAnimationFrame === "function") cancelAnimationFrame(rafId);
    if (timerId !== null) clearTimeout(timerId);
  };
}

export function archBlockKey(raw: PageBlock): string | null {
  const b = raw.kind === "visual" ? { ...raw, ...normalizeVisualBlock(raw) } : raw;
  return b.kind === "diagram" && isRecord(b.arch) ? JSON.stringify(b.arch) : null;
}

export function mountCcPageAfterPaint(
  getEl: () => CcPageElement | null,
  getDoc: () => PageDoc,
  opts: { defer?: boolean; ensureDefined?: () => Promise<void>; visualRenderer?: VisualRenderer } = {},
): () => void {
  let cancelled = false, applied = false;
  const apply = () => {
    if (cancelled) return;
    const host = getEl();
    if (!host || !host.isConnected) return;
    host.visualRenderer = opts.visualRenderer ?? renderFlowVisual;
    host.doc = getDoc();
    applied = true;
  };
  const start = () => {
    if (cancelled) return;
    if (opts.ensureDefined) void opts.ensureDefined().then(apply);
    else if (typeof customElements !== "undefined" && customElements.get("cc-page")) apply();
    else void ensureCcPageDefined().then(apply);
  };
  const cancelSchedule = opts.defer === false ? (start(), () => {}) : scheduleAfterPaint(start);
  return () => {
    cancelled = true;
    cancelSchedule();
    const host = getEl();
    if (applied && host) host.doc = null;
  };
}

export function readDriveFromSearch(search = typeof window !== "undefined" ? window.location.search : ""): string | null {
  if (!search) return null;
  const raw = new URLSearchParams(search).get("drive")?.trim() ?? "";
  return raw && !/[\u0000-\u001f\u007f/\s]/.test(raw) && raw !== ".." ? raw : null;
}

export function resolveStandaloneHref(href: string, search = typeof window !== "undefined" ? window.location.search : ""): string {
  if (!parseLinkedPageId(href) || href.includes("?")) return href;
  const drive = readDriveFromSearch(search);
  return drive ? `${href}?drive=${encodeURIComponent(drive)}` : href;
}

export function CcPageView({
  doc, headless = false, mode = "dashboard", deferMount = false, visualKind, className,
}: {
  doc: PageDoc; headless?: boolean; mode?: "dashboard" | "standalone"; deferMount?: boolean; visualKind?: string; className?: string;
}) {
  const ref = React.useRef<HTMLElement>(null), docRef = React.useRef(doc);
  docRef.current = doc;
  const docKey = React.useMemo(() => JSON.stringify(doc), [doc]);
  const onOpenPage = React.useContext(PageLinkContext), openRef = React.useRef(onOpenPage);
  openRef.current = onOpenPage;

  React.useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const unmountDoc = mountCcPageAfterPaint(() => ref.current as CcPageElement | null, () => docRef.current, { defer: deferMount });
    const onOpen = (ev: Event) => {
      const detail = (ev as CustomEvent<{ route?: unknown; fromCustom?: boolean }>).detail;
      if (!detail || (mode === "standalone" && detail.fromCustom)) return;
      const href = resolveSafeHref(detail.route);
      if (!href) return;
      const pageId = parseLinkedPageId(href);
      if (mode === "dashboard" && pageId && openRef.current) openRef.current(pageId);
      else if (mode === "standalone" && href.startsWith("/")) window.location.assign(resolveStandaloneHref(href));
      else window.open(href, "_blank", "noopener,noreferrer");
    };
    el.addEventListener("cc-open", onOpen);
    return () => { unmountDoc(); el.removeEventListener("cc-open", onOpen); };
  }, [docKey, mode, deferMount]);

  return React.createElement("cc-page", {
    ref,
    className: cn("cc-page-host block min-w-0 max-w-full", className),
    headless: headless ? "" : undefined,
    "data-cc-page": mode,
    "data-visual": visualKind || undefined,
    "data-arch-engine": visualKind === "arch" ? "cc-ui" : undefined,
  });
}

/* ---------- Standalone read-only page boot contract (<script id="ccu-page">) ---------- */

export function parseStandalonePagePayload(raw: unknown): LinkedPageData | null {
  if (!isRecord(raw)) return null;
  const id = nonEmptyText(raw.id), title = nonEmptyText(raw.title) || id;
  if (!title && !Array.isArray(raw.page_blocks) && !Array.isArray(raw.blocks)) return null;
  const rawBlocks = Array.isArray(raw.page_blocks) ? raw.page_blocks : Array.isArray(raw.blocks) ? raw.blocks : [];
  return {
    id: id || "page",
    title: title || "Page",
    story: typeof raw.story === "string" && raw.story.trim() ? raw.story : typeof raw.summary === "string" && raw.summary.trim() ? raw.summary : null,
    glance: isRecord(raw.glance) ? (raw.glance as DecisionGlance) : null,
    page_blocks: rawBlocks as PageBlock[],
    links: isRecord(raw.links) ? (raw.links as LinkMap) : {},
  };
}

export function findStandalonePageScript(doc: Pick<Document, "getElementById"> | null | undefined = typeof document !== "undefined" ? document : null): { textContent: string | null } | null {
  if (!doc) return null;
  const el = doc.getElementById("ccu-page");
  if (!el || el.tagName?.toUpperCase() !== "SCRIPT") return null;
  return (el.getAttribute("type") ?? "").trim().toLowerCase().split(";")[0]?.trim() === "application/json" ? el : null;
}

export function readStandalonePage(
  doc: Pick<Document, "getElementById"> | null | undefined = typeof document !== "undefined" ? document : null,
): { found: false } | { found: true; page: LinkedPageData | null; error: string | null } {
  const el = findStandalonePageScript(doc);
  if (!el) return { found: false };
  try {
    const page = parseStandalonePagePayload(JSON.parse(el.textContent ?? ""));
    return page ? { found: true, page, error: null } : { found: true, page: null, error: "Standalone page payload is empty or invalid." };
  } catch {
    return { found: true, page: null, error: "Standalone page payload could not be parsed." };
  }
}

export function StandalonePageApp({ page, error = null, search }: { page: LinkedPageData | null; error?: string | null; search?: string }) {
  const doc = React.useMemo(() => (page ? toCcPageDoc(page, { standalone: true }) : null), [page]);
  const driveId = readDriveFromSearch(search);
  return (
    <main id="standalone-page" className="standalone-page mx-auto flex w-full max-w-[56rem] flex-col gap-3 px-3 py-4 sm:px-5 sm:py-6" data-readonly-page="true" data-page-id={page?.id || undefined}>
      {driveId && (
        <a className="standalone-back-link inline-flex min-h-11 items-center gap-1.5 self-start text-[0.9375rem] font-semibold text-primary underline underline-offset-4 hover:opacity-80 [overflow-wrap:anywhere]" href={`/#/drives/${encodeURIComponent(driveId)}`}>
          ← Back to drive
        </a>
      )}
      {doc ? (
        <CcPageView doc={doc} mode="standalone" />
      ) : (
        <section className="rounded-lg border border-border bg-card p-5 text-card-foreground">
          <h1 className="m-0 text-lg font-semibold">Page unavailable</h1>
          <p className="mt-1.5 mb-0 text-sm text-muted-foreground">{error || "This read-only page could not be loaded."}</p>
        </section>
      )}
    </main>
  );
}
