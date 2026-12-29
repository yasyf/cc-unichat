import * as React from "react";
import { cn } from "cn";
import type {
  ArchDoc, BeforeAfterImage, Block, CompareOption, DocOption, Glance, PageDoc,
  PrSections, StatusItem, StatusState, StoryBeat, TableCell, TableRow,
} from "cc-ui";
import { isRecord, nonEmptyText } from "./types";

export type LinkMap = Readonly<Record<string, string | null | undefined>>;
export type Tone = "plain" | "info" | "good" | "warn" | "bad";
export interface DecisionGlance { tone?: string | null; status?: string | null; changed?: string | null; next?: string | null }
export interface ChangeDetailSections {
  title?: string | null; description?: string | null; summary?: string | null; refresher?: string | null;
  stored_data?: string | null; surprise?: string | null; hate_most?: string | null; show_me?: string | null; plan?: string | null; port?: string | null;
}
export interface ChangeDetail {
  title?: string | null; body?: string | null; sections?: ChangeDetailSections | null; files?: readonly string[] | null;
  checks?: Readonly<Record<string, string>> | null; base?: string | null; branch?: string | null; url?: string | null;
  recommended?: string | null; reason?: string | null;
}
export interface ChangeRenderContext { title?: string | null; recommended?: string | null; reason?: string | null; }
export interface PageBlock {
  kind: string; id?: string | null; title?: string | null; text?: string | null; group?: string | null; tab?: string | null; fold?: boolean | null; visual?: string | null;
  change?: string | null; change_detail?: ChangeDetail | null; columns?: readonly unknown[] | null; rows?: readonly unknown[] | null;
  recommended?: string | null; reason?: string | null;
  options?: readonly { label?: string | null; detail?: string | null; cost?: string | null; [key: string]: unknown }[] | null;
  [key: string]: unknown;
}
export interface LinkedPageData {
  id: string; title: string; story: string | null; glance: DecisionGlance | null;
  page_blocks: readonly PageBlock[]; links: LinkMap | null;
}
export interface RichTextProps { text?: string | null; links?: LinkMap | null; }
export interface BlocksProps {
  blocks?: readonly PageBlock[] | null; story?: string | null; glance?: DecisionGlance | null;
  links?: LinkMap | null; changeContext?: ChangeRenderContext | null; deferMount?: boolean;
  renderCustom?: (block: PageBlock) => React.ReactNode;
}
export interface CcPageDocInput {
  id?: string | null; title?: string | null; story?: string | null; glance?: DecisionGlance | null;
  page_blocks?: readonly PageBlock[] | null; links?: LinkMap | null; changeContext?: ChangeRenderContext | null;
}

type Rec = Record<string, unknown>;
type CcPageElement = HTMLElement & { doc: PageDoc | null };

export const PageLinkContext = React.createContext<((pageId: string) => void) | null>(null);
export function PageLinkProvider({ onOpenPage, children }: { onOpenPage: ((pageId: string) => void) | null; children: React.ReactNode }) {
  return <PageLinkContext.Provider value={onOpenPage}>{children}</PageLinkContext.Provider>;
}

const VALID_TONES = new Set<Tone>(["plain", "info", "good", "warn", "bad"]);
const VALID_STATUS_STATES = new Set<StatusState>(["todo", "pending", "working", "waiting", "blocked", "failed", "done", "skipped", "stopped"]);
const ARCH_KINDS = new Set(["actor", "app", "service", "worker", "store", "log", "external", "artifact", "doc"]);
const ARCH_MEDIA = new Set(["memory", "disk", "bucket", "keys", "pages"]);
const ARCH_STORES = new Set(["store", "log"]);
const ARCH_ID_RE = /^[a-z][a-z0-9-]{0,39}$/;
const CHANGE_SECTION_KEYS: ReadonlyArray<keyof ChangeDetailSections & keyof PrSections> = [
  "summary", "refresher", "stored_data", "surprise", "hate_most", "show_me", "plan", "port",
];
const PAGE_ID_RE = /^page-dec-([0-9]+)$/;
const LINKED_PAGE_ID_RE = /^page-[A-Za-z0-9._-]+$/;
const RELATIVE_PATH_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~/-]*$/;
const SCHEME_PREFIX_RE = /^[a-zA-Z][a-zA-Z0-9+.-]*:/;
const SAFE_DATA_IMAGE_RE = /^data:image\/(?:png|jpeg|jpg|gif|webp|avif)(?:;[a-z0-9.+-]+=[a-z0-9.+-]+)*(?:;base64)?,/i;
const PAGE_LINK_RE = /\{page-dec-([0-9]+)\|([^{}|\r\n]+)\}/g;
const REF_LINK_RE = /\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}/g;
const INLINE_REWRITE_RE = /`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)|<(https?:\/\/[^|>\s]+)\|([^>\r\n]+)>|<(https?:\/\/[^|>\s]+)>/g;
const LINK_CLS = "inline-page-link text-primary underline underline-offset-2 hover:opacity-80 focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-2 rounded-xs";

const asRecs = (v: unknown): Rec[] => (Array.isArray(v) ? v.filter(isRecord) : []);
const normalizeTone = (v: unknown, fb: Tone = "plain"): Tone => (typeof v === "string" && VALID_TONES.has(v as Tone) ? (v as Tone) : fb);
const normStatusState = (v: unknown, fb: StatusState = "waiting"): StatusState =>
  typeof v === "string" && VALID_STATUS_STATES.has(v as StatusState) ? (v as StatusState) : fb;
const normEq = (a: unknown, b: unknown) => {
  const l = nonEmptyText(a).replace(/\s+/g, " ").toLowerCase(), r = nonEmptyText(b).replace(/\s+/g, " ").toLowerCase();
  return Boolean(l && r && l === r);
};
const escMd = (s: string) => s.replace(/[\[\]]/g, (c) => (c === "[" ? "(" : ")"));
const safeSlug = (raw: string, fb: string): string => {
  const s = raw.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 38);
  return /^[a-z]/.test(s) ? s : `${fb}-${s || "1"}`.slice(0, 40);
};

/* ---------- Scoped link helpers & inline RichText for DecisionPanel controls ---------- */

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
  return Object.prototype.hasOwnProperty.call(links, target) && typeof links[target] === "string" ? resolveSafeHref(links[target]) : null;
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

const SafeLink = ({ href, label }: { href: string; label: string }) => {
  const onOpenPage = React.useContext(PageLinkContext), pageId = onOpenPage ? parseLinkedPageId(href) : null;
  return (
    <a className={LINK_CLS} href={href} target="_blank" rel="noopener noreferrer"
      onClick={pageId ? (ev) => {
        if (ev.defaultPrevented || ev.button !== 0 || ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey) return;
        ev.preventDefault();
        onOpenPage!(pageId);
      } : undefined}
    >{label}</a>
  );
};

export function RichText({ text, links = null }: RichTextProps) {
  if (typeof text !== "string" || !text) return null;
  const mapped = isRecord(links), re = new RegExp((mapped ? REF_LINK_RE : PAGE_LINK_RE).source, "g"), out: React.ReactNode[] = [];
  let last = 0, m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    const label = m[2].trim();
    if (!label) continue;
    if (m.index > last) out.push(text.slice(last, m.index));
    const href = mapped ? resolveLinkTarget(m[1], links) : `/api/pages/page-dec-${m[1]}`;
    out.push(href ? <SafeLink key={m.index} href={href} label={label} /> : label);
    last = m.index + m[0].length;
  }
  if (last < text.length) out.push(text.slice(last));
  return <>{out}</>;
}

/* ---------- Card-to-block mapping into cc-ui PageDoc ---------- */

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
  if (block.kind !== "visual") return block;
  const visual = nonEmptyText(block.visual), source = typeof block.source === "string" ? block.source : "", caption = block.caption;
  let norm: PageBlock = visual === "mermaid" || visual === "dot"
    ? { kind: "diagram", format: visual, source, caption }
    : visual === "code" || visual.startsWith("code:")
      ? { kind: "code", language: visual.startsWith("code:") ? visual.slice(5) : "", source, caption }
      : { kind: "code", language: visual, source, caption };
  if (visual === "chart" || visual === "compare" || visual === "arch") {
    try {
      const p = JSON.parse(source) as Rec;
      if (p && typeof p === "object") {
        if (visual === "chart") norm = Array.isArray(p.data) ? { ...p, kind: "chart", caption: caption ?? p.caption } : { kind: "chart", spec: p, caption };
        else if (visual === "compare" && Array.isArray(p.options)) norm = { kind: "compare", options: p.options, caption };
        else if (visual === "arch") norm = { kind: "diagram", arch: p, caption };
        else norm = { kind: "code", language: "json", source, caption };
      } else norm = { kind: "code", language: "json", source, caption };
    } catch { norm = { kind: "code", language: "json", source, caption }; }
  }
  return { ...block, ...norm };
}

export function normalizeArchDoc(raw: unknown): ArchDoc | null {
  if (!isRecord(raw) || !Array.isArray(raw.nodes) || !raw.nodes.length) return null;
  const title = nonEmptyText(raw.title) || nonEmptyText(raw.name) || "Architecture diagram";
  const name = nonEmptyText(raw.name) || safeSlug(title, "arch");
  const used = new Set<string>(), gMap = new Map<string, string>(), nMap = new Map<string, string>(), sMap = new Map<string, string>();
  const alloc = (rawId: string, prefix: string): string => {
    const base = ARCH_ID_RE.test(rawId) ? rawId : safeSlug(rawId, prefix);
    let cand = base, n = 2;
    while (used.has(cand)) cand = `${base.slice(0, 35)}-${n++}`;
    used.add(cand);
    return cand;
  };
  const gKind = new Map<string, string>(), rawGroups = asRecs(raw.groups);
  for (const g of rawGroups) { const r = nonEmptyText(g.id); if (r && !gMap.has(r)) gMap.set(r, alloc(r, "g")); }
  const groups = rawGroups.flatMap<Rec>((g) => {
    const r = nonEmptyText(g.id), id = gMap.get(r);
    if (!id) return [];
    const k = g.kind === "machine" || g.kind === "process" || g.kind === "zone" ? g.kind : "zone";
    gKind.set(id, k);
    return [{ ...g, id, label: nonEmptyText(g.label) || r, kind: k }];
  }).map((g) => {
    const c: Rec = { ...g };
    const parent = g.kind === "process" ? gMap.get(nonEmptyText(g.in)) : undefined;
    if (parent && gKind.get(parent) === "machine") c.in = parent;
    else { if (g.kind === "process") c.kind = "zone"; delete c.in; }
    return c;
  });
  const validGroups = new Set(groups.map((g) => g.id as string));

  const normNodes = (list: unknown): Rec[] => asRecs(list).flatMap((n) => {
    const rawId = nonEmptyText(n.id);
    if (!rawId) return [];
    const id = nMap.get(rawId) ?? alloc(rawId, "n");
    nMap.set(rawId, id);
    const hasStore = n.medium != null || Array.isArray(n.holds) || nonEmptyText(n.tag) !== "";
    const kind = ARCH_KINDS.has(nonEmptyText(n.kind)) ? nonEmptyText(n.kind) : hasStore ? "store" : "service";
    const isStore = ARCH_STORES.has(kind), medium = isStore ? (ARCH_MEDIA.has(nonEmptyText(n.medium)) ? nonEmptyText(n.medium) : "disk") : undefined;
    const grp = n.group != null ? gMap.get(nonEmptyText(n.group)) : undefined;
    const out: Rec = { ...n, id, kind, name: nonEmptyText(n.name) || rawId, role: nonEmptyText(n.role) || nonEmptyText(n.about) || medium || nonEmptyText(n.name) || rawId };
    if (isStore) out.medium = medium; else { delete out.medium; delete out.tag; delete out.holds; }
    if (grp && validGroups.has(grp)) out.group = grp; else delete out.group;
    if (Array.isArray(n.nodes) && n.nodes.length) out.nodes = normNodes(n.nodes); else delete out.nodes;
    return [out];
  });
  const nodes = normNodes(raw.nodes);
  if (!nodes.length) return null;

  const out: Rec = { ...raw, arch: 1, name, title, nodes };
  if (groups.length) out.groups = groups; else delete out.groups;
  const mapN = (v: unknown) => nMap.get(nonEmptyText(v));
  const edges = asRecs(raw.edges).flatMap((e) => { const from = mapN(e.from), to = mapN(e.to); return from && to && from !== to ? [{ ...e, from, to }] : []; });
  if (edges.length) out.edges = edges; else delete out.edges;
  const normSteps = (list: unknown, isPath: boolean) => asRecs(list).flatMap((s) => {
    const from = mapN(s.from), to = mapN(s.to), say = nonEmptyText(s.say);
    if (!from || !to || !say) return [];
    const copy: Rec = { ...s, from, to, say };
    if (!isPath) delete copy.waitsFor;
    return [copy];
  });
  if (isRecord(raw.path)) {
    const steps = normSteps(raw.path.steps, true);
    if (steps.length) out.path = { ...raw.path, title: nonEmptyText(raw.path.title) || "Path", steps }; else delete out.path;
  }
  if (Array.isArray(raw.stories)) {
    const seen = new Set<string>();
    const stories = asRecs(raw.stories).flatMap((s, i) => {
      const label = nonEmptyText(s.label), steps = normSteps(s.steps, false);
      if (!label || !steps.length || seen.has(label)) return [];
      seen.add(label);
      const rawId = nonEmptyText(s.id) || safeSlug(label, `story-${i + 1}`), id = alloc(rawId, `story-${i + 1}`);
      sMap.set(rawId, id);
      return [{ ...s, id, label, steps }];
    });
    if (stories.length) out.stories = stories; else delete out.stories;
  }
  if (Array.isArray(raw.notes)) {
    const notes = asRecs(raw.notes).flatMap<Rec>((n) => {
      const text = nonEmptyText(n.text);
      if (!text) return [];
      if (n.on != null) { const on = mapN(n.on); return on ? [{ on, text }] : []; }
      if (isRecord(n.edge)) {
        const from = mapN(n.edge.from), to = mapN(n.edge.to);
        if (from && to && edges.some((e) => (e.from === from && e.to === to) || (e.from === to && e.to === from))) return [{ edge: { from, to }, text }];
      }
      return [];
    });
    if (notes.length) out.notes = notes; else delete out.notes;
  }
  if (isRecord(raw.start)) {
    const start: Rec = {};
    if (raw.start.node != null && mapN(raw.start.node)) start.node = mapN(raw.start.node);
    if (raw.start.story != null && sMap.get(nonEmptyText(raw.start.story))) start.story = sMap.get(nonEmptyText(raw.start.story));
    if (Object.keys(start).length) out.start = start; else delete out.start;
  }
  return out as unknown as ArchDoc;
}

const normRec = (raw: unknown): string =>
  typeof raw === "string" ? raw.trim() : isRecord(raw) ? (nonEmptyText(raw.label) || nonEmptyText(raw.title) || nonEmptyText(raw.name)) : "";

function normTableRows(rawRows: unknown, links: LinkMap | null): TableRow[] {
  const cell = (c: unknown): TableCell => isRecord(c)
    ? (typeof c.tone === "string" && VALID_TONES.has(c.tone as Tone)
      ? { text: rewriteLinksForCcPage(typeof c.text === "string" ? c.text : String(c.text ?? ""), links), tone: c.tone as Tone }
      : rewriteLinksForCcPage(typeof c.text === "string" ? c.text : String(c.text ?? ""), links))
    : rewriteLinksForCcPage(typeof c === "string" ? c : String(c ?? ""), links);
  return (Array.isArray(rawRows) ? rawRows : []).flatMap<TableRow>((row) => {
    const rawCells = Array.isArray(row) ? row : isRecord(row) && Array.isArray(row.cells) ? row.cells : null;
    if (!rawCells) return [];
    const cells = rawCells.map(cell);
    if (!cells.some((c) => (typeof c === "string" ? c : c.text).trim())) return [];
    return isRecord(row) && typeof row.tone === "string" && VALID_TONES.has(row.tone as Tone) ? [{ cells, tone: row.tone as Tone }] : [cells];
  });
}

function convertBlock(
  rawBlock: PageBlock,
  links: LinkMap | null,
  opts: { standalone?: boolean; changeContext?: ChangeRenderContext | null; onHoistGlance?: (g: Glance) => boolean } = {},
): Block[] {
  const b = normalizeVisualBlock(rawBlock), rw = (v: unknown) => rewriteLinksForCcPage(v, links), standalone = Boolean(opts.standalone);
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
      if (happened && matters) return [{ ...base, kind: "story", happened, matters, ...(rulings.length ? { rulings } : {}) }];
      const parts = [happened && `**What happened:** ${happened}`, matters && `**Why it matters:** ${matters}`, ...rulings.map((r) => `> ${r}`)].filter(Boolean);
      return [{ ...base, kind: "text", text: parts.join("\n\n") }];
    }
    case "table": {
      const cols = Array.isArray(b.columns) ? b.columns.map((c) => rw(typeof c === "string" ? c : String(c ?? ""))) : [], rows = normTableRows(b.rows, links);
      if (!rows.length) return [];
      const n = Math.max(cols.length, ...rows.map((r) => (Array.isArray(r) ? r.length : r.cells.length)));
      const text = cap ? (base.text && !base.text.includes(cap) ? `${base.text} — ${cap}` : base.text || cap) : base.text;
      return [{ ...base, ...(text ? { text } : {}), kind: "table", columns: Array.from({ length: n }, (_, i) => cols[i] ?? ""), rows }];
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
      if (recText && !base.group && !base.fold) out.push({ kind: "callout", tone: "info", title: recommended ? `Recommended: ${recommended}` : "Recommendation", text: recText });
      else if (recText) {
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
        if (standalone) return [nonEmptyText(s.label) && `**${nonEmptyText(s.label)}**`, rw(s.alt), rw(s.caption)].filter(Boolean).join("\n\n") || "Image available in the live dashboard.";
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
      const note = base.text && !normEq(base.text, st) && !normEq(base.text, nx) && !normEq(base.text, ch) ? base.text : "";
      if (st || ch || nx) {
        const g: Glance = { tone: normalizeTone(b.tone, "info"), status: st, ...(ch ? { changed: ch } : {}), next: nx, ...(why ? { why } : {}) };
        if (!base.group && !base.fold && opts.onHoistGlance?.(g)) return note ? [{ kind: "text", text: note }] : [];
        return [{ ...base, kind: "callout", tone: g.tone, text: [st && `**Status:** ${st}`, ch && `**What changed:** ${ch}`, nx && `**Next:** ${nx}${why ? ` — ${why}` : ""}`, note].filter(Boolean).join("\n\n") }];
      }
      return nonEmptyText(b.state) || base.text ? [{ ...base, kind: "status", state: normStatusState(b.state), text: base.text ?? "" }] : [];
    }
    case "links": {
      const items = asRecs(Array.isArray(b.items) ? b.items : b.links).flatMap((it) => {
        const href = !it.href && !it.url && typeof it.target === "string" ? resolveLinkTarget(it.target, links) : resolveSafeHref(it.href || it.url || "");
        const label = nonEmptyText(it.label) || nonEmptyText(it.title) || (href ? urlLabel(href) : "");
        if (!label) return [];
        const note = rw(nonEmptyText(it.note) || nonEmptyText(it.description));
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
    case "image":
    case "video": {
      if (standalone) {
        const chapters = b.kind === "video" ? asRecs(b.chapters).map((c) => nonEmptyText(c.label)).filter(Boolean) : [];
        const bits = [base.text, rw(b.alt), cap, chapters.length ? `Chapters: ${chapters.join(", ")}` : ""].filter((v, i, a): v is string => Boolean(v) && a.indexOf(v) === i);
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || (b.kind === "video" ? "Video" : "Image"), text: bits.join("\n\n") || `${b.kind === "video" ? "Video" : "Image"} available in the live dashboard.` }];
      }
      const src = resolveSafeImageSrc(b.src) || (b.kind === "video" && typeof b.src === "string" && b.src.startsWith("/") ? b.src : null);
      if (!src) return [{ ...base, kind: "text", text: `Unsupported ${b.kind} source.` }];
      const poster = b.kind === "video" && b.poster ? resolveSafeImageSrc(b.poster) ?? undefined : undefined;
      return [b.kind === "video"
        ? { ...base, kind: "video", src, ...(poster ? { poster } : {}), ...(typeof b.alt === "string" ? { alt: b.alt } : {}), ...(cap ? { caption: cap } : {}), ...(Array.isArray(b.chapters) ? { chapters: b.chapters } : {}) }
        : { ...base, kind: "image", src, alt: typeof b.alt === "string" ? b.alt : "", ...(cap ? { caption: cap } : {}) }];
    }
    case "change": {
      const cid = nonEmptyText(b.change) || nonEmptyText(b.key), det = isRecord(b.change_detail) ? b.change_detail : null;
      const rawSec = isRecord(det?.sections) ? det!.sections : isRecord(b.sections) ? (b.sections as Rec) : null;
      const desc = rw(rawSec?.description ?? det?.body ?? rawSec?.body), sections: PrSections = {};
      if (desc) sections.body = desc;
      if (rawSec) for (const k of CHANGE_SECTION_KEYS) { const v = rw(rawSec[k]); if (v && (!desc || !desc.toLowerCase().includes(v.toLowerCase()))) sections[k] = v; }
      const checks: Record<string, string> = {}, rawChecks = isRecord(det?.checks) ? det!.checks : isRecord(b.checks) ? (b.checks as Rec) : null;
      if (rawChecks) for (const [k, v] of Object.entries(rawChecks)) if (nonEmptyText(k) && typeof v === "string" && v.trim()) checks[nonEmptyText(k)] = v.trim();
      const files = (Array.isArray(det?.files) ? det!.files : Array.isArray(b.files) ? (b.files as unknown[]) : []).map(nonEmptyText).filter(Boolean);
      const safeUrl = resolveSafeHref(det?.url ?? b.url), rec = normRec(det?.recommended ?? b.recommended), reason = rw(det?.reason ?? b.reason);
      const baseRef = nonEmptyText(det?.base ?? b.base), branchRef = nonEmptyText(det?.branch ?? b.branch);
      const hasRichPr = Boolean(det || Object.keys(sections).length || Object.keys(checks).length || files.length || safeUrl || baseRef || branchRef || nonEmptyText(b.headline) || isRecord(b.lead));
      if (!hasRichPr) {
        if (!cid && !base.title && !base.text) return [];
        const bits = [cid && cid !== base.title ? `Change \`${cid}\`` : "", base.text || (b.change_detail === null ? "Change details unavailable." : "")].filter(Boolean);
        return [{ ...base, kind: "callout", tone: "plain", title: base.title || cid || "Change", text: bits.join("\n\n") || `Change \`${cid}\`` }];
      }
      const ctx = opts.changeContext;
      const showRec = Boolean((rec || reason) && !((!rec || normEq(rec, ctx?.recommended)) && (!reason || normEq(reason, ctx?.reason))));
      const rawTitle = nonEmptyText(rawSec?.title) || nonEmptyText(det?.title) || base.title || cid || "Change";
      const out: Block[] = [];
      if (showRec) out.push({ kind: "callout", tone: "info", title: rec ? `Recommended: ${rec}` : "Recommendation", text: reason || rec });
      out.push({
        ...base, kind: "change", key: cid || undefined, title: normEq(rawTitle, ctx?.title) ? (cid || "") : rawTitle,
        ...(baseRef ? { base: baseRef } : {}), ...(branchRef ? { branch: branchRef } : {}),
        ...(safeUrl ? { url: safeUrl } : {}), ...(Object.keys(checks).length ? { checks } : {}),
        ...(files.length ? { files } : {}), ...(Object.keys(sections).length ? { sections } : {}),
      });
      return out;
    }
    case "custom":
      return standalone ? [{ ...base, kind: "callout", tone: "plain", title: base.title || "Interactive preview", text: base.text || "Interactive preview is available in the live dashboard." }] : [];
    case "tasks": case "progress": case "path": case "timeline": case "diff": case "run": {
      const hasInline =
        (b.kind === "tasks" && Array.isArray(b.tasks) && b.tasks.length > 0) ||
        ((b.kind === "progress" || b.kind === "path") && Array.isArray(b.steps) && b.steps.length > 0) ||
        (b.kind === "timeline" && Array.isArray(b.events) && b.events.length > 0) ||
        (b.kind === "diff" && Array.isArray(b.files) && b.files.length > 0) ||
        (b.kind === "run" && (b.result != null || b.status != null || (Array.isArray(b.steps) && b.steps.length > 0) || (Array.isArray(b.produced) && b.produced.length > 0)));
      if (!hasInline) return [];
      const copy: Rec = { ...b, ...base };
      delete copy.scope;
      delete copy.card;
      return [copy as unknown as Block];
    }
    default: return [];
  }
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
      blocks.push(...convertBlock(raw, links, {
        standalone: opts.standalone,
        changeContext: input.changeContext,
        onHoistGlance: (g) => (glance ? false : ((glance = g), true)),
      }));
    }
  }
  return { title, ...(summary ? { summary } : {}), ...(glance ? { glance } : {}), blocks };
}

/* ---------- Lazy browser-only <cc-page> registration, deferred mount & React host ---------- */

let ccPageReady: Promise<void> | null = null;
export function ensureCcPageDefined(): Promise<void> {
  if (typeof HTMLElement === "undefined" || typeof customElements === "undefined") return Promise.resolve();
  if (customElements.get("cc-page")) return Promise.resolve();
  return (ccPageReady ??= import("cc-ui").then(() => undefined));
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
  const b = normalizeVisualBlock(raw);
  return b.kind === "diagram" && isRecord(b.arch) ? JSON.stringify(b.arch) : null;
}

export function mountCcPageAfterPaint(
  getEl: () => CcPageElement | null,
  getDoc: () => PageDoc,
  opts: { defer?: boolean; ensureDefined?: () => Promise<void> } = {},
): () => void {
  let cancelled = false;
  const apply = () => {
    if (cancelled) return;
    const host = getEl();
    if (!host || !host.isConnected) return;
    host.doc = getDoc();
  };
  const start = () => {
    if (cancelled) return;
    if (opts.ensureDefined) void opts.ensureDefined().then(apply);
    else if (typeof customElements !== "undefined" && customElements.get("cc-page")) apply();
    else void ensureCcPageDefined().then(apply);
  };
  const cancelSchedule = opts.defer === false ? (start(), () => {}) : scheduleAfterPaint(start);
  return () => { cancelled = true; cancelSchedule(); };
}

export function readDriveFromSearch(search = typeof window !== "undefined" ? window.location.search : ""): string | null {
  if (!search) return null;
  const raw = new URLSearchParams(search).get("drive")?.trim() ?? "";
  return raw && !/[\u0000-\u001f\u007f/\s]/.test(raw) && raw !== ".." ? raw : null;
}

export function resolveStandaloneHref(href: string, search = typeof window !== "undefined" ? window.location.search : ""): string {
  if (!parseLinkedPageId(href)) return href;
  const drive = readDriveFromSearch(search);
  return drive ? `${href}?drive=${encodeURIComponent(drive)}` : href;
}

export function CcPageView({
  doc, headless = false, mode = "dashboard", deferMount = false, className,
}: {
  doc: PageDoc; headless?: boolean; mode?: "dashboard" | "standalone"; deferMount?: boolean; className?: string;
}) {
  const ref = React.useRef<HTMLElement>(null), docRef = React.useRef(doc);
  docRef.current = doc;
  const docKey = React.useMemo(() => JSON.stringify(doc), [doc]);
  const onOpenPage = React.useContext(PageLinkContext), openRef = React.useRef(onOpenPage);
  openRef.current = onOpenPage;

  React.useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const cancelMount = mountCcPageAfterPaint(() => ref.current as CcPageElement | null, () => docRef.current, { defer: deferMount });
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
    return () => { cancelMount(); el.removeEventListener("cc-open", onOpen); };
  }, [docKey, mode, deferMount]);

  return React.createElement("cc-page", {
    ref,
    className: cn("cc-page-host block min-w-0 max-w-full", className),
    headless: headless ? "" : undefined,
    "data-cc-page": mode,
  });
}

export function Blocks({ blocks, story = null, glance = null, links = null, changeContext = null, deferMount = true, renderCustom }: BlocksProps) {
  const rawList = Array.isArray(blocks) ? blocks : [];
  if (!rawList.length && !story && !glance) return null;
  const out: React.ReactNode[] = [];
  let run: PageBlock[] = [], first = true, seg = 0;
  const flush = () => {
    if (!first && !run.length) return;
    const doc = first
      ? toCcPageDoc({ story, glance, page_blocks: run, links, changeContext })
      : toCcPageDoc({ page_blocks: run, links, changeContext });
    first = false;
    run = [];
    if (doc.summary || doc.glance || doc.blocks.length) out.push(<CcPageView key={`seg-${seg++}`} doc={doc} headless deferMount={deferMount} />);
  };
  for (let i = 0; i < rawList.length; i += 1) {
    const b = rawList[i];
    if (!b || typeof b !== "object" || typeof b.kind !== "string") continue;
    if (b.kind === "custom") {
      flush();
      const rendered = renderCustom ? renderCustom(b) : null;
      if (rendered !== null && rendered !== undefined && rendered !== false) {
        out.push(
          <section key={nonEmptyText(b.id) || `custom-${i}`} className="pb-block flex min-w-0 flex-col gap-1" data-block-kind="custom">
            {nonEmptyText(b.title) && <h3 className="pb-block-title m-0 text-[0.9375rem] font-semibold leading-snug break-words">{b.title}</h3>}
            {rendered}
          </section>,
        );
      }
      continue;
    }
    run.push(b);
  }
  flush();
  return out.length ? <>{out}</> : null;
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
