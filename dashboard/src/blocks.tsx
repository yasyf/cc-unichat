import * as React from "react";
import { cn } from "cn";
import { mount as mountArchMap, validate as validateArchDoc, type ArchDoc } from "cc-ui/arch-map";
import { isRecord, nonEmptyText } from "./types";
import { Badge, Button, Card, ChevronIcon, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";

export type LinkMap = Readonly<Record<string, string | null | undefined>>;
export type Tone = "plain" | "info" | "good" | "warn" | "bad";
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
export interface RichTextProps { text?: string | null; links?: LinkMap | null; }
export interface BlocksProps {
  blocks?: readonly PageBlock[] | null;
  links?: LinkMap | null;
  changeContext?: ChangeRenderContext | null;
  renderCustom?: (block: PageBlock) => React.ReactNode;
}
type Rec = Record<string, unknown>;
type FlowDir = "LR" | "RL" | "TD" | "BT";
type GraphGroup = { id: string; label: string; parentId?: string };
type GraphNode = { id: string; label: string; sub?: string; shape?: "diamond" | "pill" | "cylinder"; group?: string };
type GraphEdge = { from: string; to: string; label: string; dashed: boolean; thick?: boolean; directed?: boolean; bidir?: boolean; invisible?: boolean };

const PageOpenContext = React.createContext<((pageId: string) => void) | null>(null);
export function PageLinkProvider({ onOpenPage, children }: { onOpenPage: ((pageId: string) => void) | null; children: React.ReactNode }) {
  return <PageOpenContext.Provider value={onOpenPage}>{children}</PageOpenContext.Provider>;
}

const PALETTE = ["#266b5c", "#2a78d6", "#eb6834", "#d99200", "#6250d6", "#d94645", "#1baf7a", "#c85b8e"];
const VALID_TONES = new Set<Tone>(["plain", "info", "good", "warn", "bad"]);
const PAGE_ID_RE = /^page-dec-([0-9]+)$/;
const LINKED_PAGE_ID_RE = /^page-[A-Za-z0-9._-]+$/;
const RELATIVE_PATH_RE = /^\/[A-Za-z0-9][A-Za-z0-9._~/-]*$/;
const SCHEME_PREFIX_RE = /^[a-zA-Z][a-zA-Z0-9+.-]*:/;
const SAFE_DATA_IMAGE_RE = /^data:image\/(?:png|jpeg|jpg|gif|webp|avif)(?:;[a-z0-9.+-]+=[a-z0-9.+-]+)*(?:;base64)?,/i;
const PAGE_LINK_RE = /\{page-dec-([0-9]+)\|([^{}|\r\n]+)\}/g;
const REF_LINK_RE = /\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}/g;
const INLINE_TOKEN_RE =
  /`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|<(https?:\/\/[^|>\s]+)\|([^>\r\n]+)>|<(https?:\/\/[^|>\s]+)>|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)|(https?:\/\/[^\s<>|]*[^\s<>|.,;:!?)\]'"`])/g;
const EMPHASIS_RE =
  /\*\*([^*\n]+)\*\*|__([^_\n]+)__|(?<=^|[\s(])\*([^*\n]+)\*(?=[\s).,;:!?]|$)|(?<=^|[\s(])_([^_\n]+)_(?=[\s).,;:!?]|$)|~~([^~\n]+)~~/g;
const CODE_TOKEN_RE =
  /("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`|\/\/[^\n]*|#[^\n]*|--[^\n]*|\b\d+(?:\.\d+)?\b|\b[A-Za-z_]\w*\b)/g;
const KEYWORDS = new Set(
  (
    "async await break case catch class const continue def default defer elif else enum export extends false " +
    "finally fn for from func function go if impl import in interface let loop match mod module new nil none " +
    "null package pass pub raise return select self struct switch table test throw true try type typeof " +
    "undefined use var where while with yield SELECT FROM WHERE JOIN INSERT INTO VALUES UPDATE SET DELETE " +
    "CREATE TABLE INDEX GROUP BY ORDER LIMIT AND OR NOT AS ON"
  ).split(" "),
);
const TONE_BOX: Record<Tone, string> = {
  plain: "border-border bg-secondary text-foreground",
  info: "border-sky-300 bg-sky-50 text-sky-950 dark:border-sky-700/60 dark:bg-sky-950/40 dark:text-sky-100",
  good: "border-emerald-300 bg-emerald-50 text-emerald-950 dark:border-emerald-700/60 dark:bg-emerald-950/40 dark:text-emerald-100",
  warn: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
  bad: "border-destructive/40 bg-destructive/10 text-destructive",
};
const TONE_CELL = "data-[tone=good]:text-emerald-700 dark:data-[tone=good]:text-emerald-300 data-[tone=warn]:text-[var(--warn-fg)] data-[tone=bad]:text-destructive";
const LINK_CLS = "inline-page-link text-primary underline underline-offset-2 hover:opacity-80 focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-2 rounded-xs";
const EYEBROW_CLS = "pb-eyebrow text-xs font-semibold uppercase tracking-wide text-muted-foreground";
const TITLE_CLS = "pb-block-title m-0 text-[0.9375rem] font-semibold leading-snug break-words";
const TABLE_WRAP_CLS = "evidence-table-wrap relative w-full max-w-full overflow-x-visible border-0 bg-transparent sm:overflow-x-auto sm:rounded-lg sm:border sm:border-border sm:bg-card focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-2";
const TABLE_ROW_CLS = "flex flex-col gap-1.5 rounded-lg border border-border bg-secondary p-3 sm:table-row sm:rounded-none sm:border-0 sm:bg-transparent sm:p-0 sm:last:[&>td]:border-b-0";
const TABLE_CELL_CLS = "flex min-w-0 flex-col gap-0.5 p-0 [overflow-wrap:anywhere] [&+td]:border-t [&+td]:border-border [&+td]:pt-1.5 sm:table-cell sm:border-b sm:border-border sm:px-3 sm:py-2 sm:align-top sm:break-words sm:[&+td]:border-t-0 sm:[&+td]:pt-2";
const STAGE_CLS = "pb-diagram-stage w-full max-w-full min-w-0 overflow-x-auto overscroll-x-contain rounded-lg border border-border bg-card focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-2 [&_.pb-graph-edge.is-active_path]:stroke-primary [&_.pb-graph-edge.is-active_path]:stroke-[2.4] [&_.pb-graph-node.is-active_rect]:stroke-primary [&_.pb-graph-node.is-active_rect]:stroke-[2.2] [&_.pb-graph-node.is-active_polygon]:stroke-primary [&_.pb-graph-node.is-active_polygon]:stroke-[2.2]";
const NON_FLOW_RE = /^(?:sequenceDiagram|stateDiagram(?:-v2)?|classDiagram|erDiagram|gantt|pie|journey|gitGraph|mindmap|timeline|quadrantChart|requirementDiagram|C4\w+|sankey-beta|xychart-beta|block-beta|packet-beta)\b/i;
const FLOW_DIRECTIVE_RE = /^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b/i;
const FLOW_SHAPES: ReadonlyArray<[string, readonly string[], GraphNode["shape"]]> = [
  ["(((", [")))"], "pill"], ["((", ["))"], "pill"], ["([", ["])"], "pill"], ["[[", ["]]"], undefined],
  ["[(", [")]"], "cylinder"], ["{{", ["}}"], undefined], ["[/", ["/]", "\\]"], undefined], ["[\\", ["\\]", "/]"], undefined],
  ["[", ["]"], undefined], ["(", [")"], undefined], ["{", ["}"], "diamond"], [">", ["]"], undefined],
];
const CHANGE_SECTIONS: ReadonlyArray<readonly [keyof ChangeDetailSections, string]> = [
  ["summary", "Summary"], ["refresher", "Refresher"], ["stored_data", "Stored data"], ["surprise", "Biggest surprise"],
  ["hate_most", "What you'll hate most"], ["show_me", "Show me"], ["plan", "Against the plan"], ["port", "Port"],
];
const FOLD_SUMMARY_CLS = "pb-fold-summary flex min-h-11 cursor-pointer list-none items-center justify-between gap-3 px-3.5 py-2.5 text-[0.9375rem] select-none hover:bg-accent focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-[-2px] [&::-webkit-details-marker]:hidden";
const trunc = (s: string, max: number) => (s.length > max ? `${s.slice(0, max - 1)}…` : s);
const asRecs = (v: unknown): Rec[] => (Array.isArray(v) ? v.filter(isRecord) : []);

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

function resolveSafeImageSrc(raw: unknown): string | null {
  if (typeof raw !== "string") return null;
  const t = raw.trim();
  if (!t || /[\u0000-\u001f\u007f\\]/.test(t) || t.startsWith("//")) return null;
  return SAFE_DATA_IMAGE_RE.test(t) || (t.startsWith("/") && !SCHEME_PREFIX_RE.test(t)) ? t : null;
}

const normalizeTone = (tone: unknown, fb: Tone = "plain"): Tone =>
  typeof tone === "string" && VALID_TONES.has(tone as Tone) ? (tone as Tone) : fb;

function statusTone(status: unknown): Tone {
  const s = String(status ?? "").toLowerCase();
  if (/^(done|merged|live|good|passed|ok)$/.test(s)) return "good";
  if (/^(failed|bad|blocked|error|fail)$/.test(s)) return "bad";
  if (/^(held|waiting|warn|ask)$/.test(s)) return "warn";
  return /^(working|running|info|planned)$/.test(s) ? "info" : "plain";
}

function urlLabel(raw: string): string {
  const pr = raw.match(/^https:\/\/github\.com\/[\w.-]+\/([\w.-]+)\/pull\/(\d+)/);
  if (pr) return `${pr[1]}#${pr[2]}`;
  const cm = raw.match(/^https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/commit\/(\w{7})/);
  if (cm) return `commit ${cm[1]}`;
  try { return new URL(raw).hostname; } catch { return raw; }
}

function tokenize(
  text: string, pattern: RegExp, onMatch: (m: RegExpExecArray) => React.ReactNode | null,
  onPlain: (slice: string, at: number) => React.ReactNode = (s) => s,
): React.ReactNode[] {
  const re = new RegExp(pattern.source, "g"), out: React.ReactNode[] = [];
  let last = 0, m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    const node = onMatch(m);
    if (node === null) continue;
    if (m.index > last) out.push(onPlain(text.slice(last, m.index), m.index));
    out.push(node);
    last = m.index + m[0].length;
  }
  if (last < text.length) out.push(onPlain(text.slice(last), last));
  return out;
}

export function parseLinkedPageId(href: unknown): string | null {
  if (typeof href !== "string") return null;
  const m = /^\/api\/pages\/([^/?#]+)$/.exec(href.trim());
  if (!m) return null;
  let decoded: string;
  try { decoded = decodeURIComponent(m[1]); } catch { return null; }
  return LINKED_PAGE_ID_RE.test(decoded) && !decoded.includes("..") ? decoded : null;
}

const SafeLink = ({ href, label }: { href: string; label: string }) => {
  const onOpenPage = React.useContext(PageOpenContext);
  const pageId = onOpenPage ? parseLinkedPageId(href) : null;
  return (
    <a
      className={LINK_CLS}
      href={href}
      target="_blank"
      rel="noopener noreferrer"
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
  const mapped = isRecord(links);
  return <>{tokenize(text, mapped ? REF_LINK_RE : PAGE_LINK_RE, (m) => {
    const label = m[2].trim();
    if (!label) return null;
    const href = mapped ? resolveLinkTarget(m[1], links) : `/api/pages/page-dec-${m[1]}`;
    return href ? <SafeLink key={m.index} href={href} label={label} /> : label;
  })}</>;
}

const emphasisNodes = (text: string, at: number): React.ReactNode => (
  <React.Fragment key={`e-${at}`}>{tokenize(text, EMPHASIS_RE, (m) => {
    const k = `${at}-${m.index}`;
    if (m[1] ?? m[2] ?? m[3]) return <strong key={k}>{m[1] ?? m[2] ?? m[3]}</strong>;
    return m[4] !== undefined ? <em key={k}>{m[4]}</em> : m[5] !== undefined ? <s key={k}>{m[5]}</s> : null;
  })}</React.Fragment>
);

function InlineText({ text, links = null }: RichTextProps) {
  if (typeof text !== "string" || !text) return null;
  const mapped = isRecord(links);
  return <>{tokenize(text, INLINE_TOKEN_RE, (m) => {
    if (m[1] !== undefined) return <code key={m.index} className="pb-inline-code rounded bg-secondary px-1 py-0.5 font-mono text-[0.85em]">{m[1]}</code>;
    if (m[2] !== undefined && m[3] !== undefined) {
      const label = m[3].trim();
      if (!label) return null;
      const href = resolveLinkTarget(m[2], links);
      return href ? <SafeLink key={m.index} href={href} label={label} /> : mapped ? label : null;
    }
    const rawUrl = m[4] ?? m[6] ?? m[8] ?? m[9], href = rawUrl ? resolveSafeHref(rawUrl) : null;
    const rawLbl = m[5] ?? m[7], label = rawLbl !== undefined ? rawLbl.trim() : href ? urlLabel(href) : "";
    return href && label ? <SafeLink key={m.index} href={href} label={label} /> : null;
  }, emphasisNodes)}</>;
}

const InlineMultiline = ({ text, links = null }: RichTextProps) => (
  <>{String(text ?? "").replace(/\r/g, "").split("\n").map((line, i) => (
    <React.Fragment key={i}>{i > 0 && <br />}<InlineText text={line} links={links} /></React.Fragment>
  ))}</>
);

function CodeView({ source, language = "" }: { source: unknown; language?: string }) {
  const clean = String(source ?? "").replace(/\n+$/, ""), lang = typeof language === "string" ? language.trim() : "";
  const lower = lang.toLowerCase(), isJson = lower === "json" || lower === "jsonc";
  const tokens = tokenize(clean, CODE_TOKEN_RE, (m) => {
    const tok = m[0];
    const cls = /^(?:\/\/|#|--)/.test(tok) ? "pb-tok-com text-muted-foreground"
      : /^["'`]/.test(tok) ? "pb-tok-str text-emerald-700 dark:text-emerald-300"
      : /^\d/.test(tok) ? "pb-tok-num text-[var(--warn-fg)]"
      : !isJson && (KEYWORDS.has(tok) || (lower === "sql" && KEYWORDS.has(tok.toUpperCase()))) ? "pb-tok-kw font-semibold text-sky-700 dark:text-sky-300"
      : !isJson && /^[A-Z][A-Za-z0-9_]*$/.test(tok) ? "pb-tok-type font-semibold" : "";
    return cls ? <span key={m.index} className={cls}>{tok}</span> : tok;
  });
  return (
    <div className="pb-code-wrap overflow-hidden rounded-lg border border-border bg-card">
      {lang && (
        <div className="pb-code-head flex items-center justify-end border-b border-border bg-secondary px-2.5 py-1">
          <Badge variant="secondary" className="pb-code-lang font-mono text-xs lowercase">{lang}</Badge>
        </div>
      )}
      <pre className="pb-code m-0 overflow-x-auto p-3 font-mono text-xs leading-relaxed whitespace-pre"><code>{tokens}</code></pre>
    </div>
  );
}

function normalizeTable(columns: unknown, rows: unknown) {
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

function TableView({ columns, rows, label = "Decision detail table", links = null }: {
  columns: unknown; rows: unknown; label?: string; links?: LinkMap | null;
}) {
  const data = normalizeTable(columns, rows);
  if (!data) return null;
  const { cols, normRows, hasCols, colCount } = data;
  return (
    <div className={TABLE_WRAP_CLS} tabIndex={0} role="region" aria-label={label}>
      <table className="evidence-table block w-full border-collapse text-left text-sm leading-snug tabular-nums sm:table">
        {hasCols && (
          <thead className="sr-only sm:not-sr-only sm:table-header-group">
            <tr>{Array.from({ length: colCount }, (_, i) => (
              <th key={i} scope="col" className="border-b border-border bg-secondary px-3 py-2 align-bottom font-semibold text-foreground break-words">
                <InlineText text={cols[i] || ""} links={links} />
              </th>
            ))}</tr>
          </thead>
        )}
        <tbody className="flex w-full flex-col gap-2.5 sm:table-row-group">
          {normRows.map((row, rIdx) => (
            <tr key={rIdx} data-tone={row.tone ?? undefined} className={cn(TABLE_ROW_CLS, TONE_CELL)}>
              {Array.from({ length: colCount }, (_, i) => {
                const cell = row.cells[i] || { text: "", tone: null }, colLabel = hasCols ? nonEmptyText(cols[i]) : "";
                return (
                  <td key={i} data-tone={cell.tone ?? undefined} className={cn(TABLE_CELL_CLS, TONE_CELL)}>
                    {colLabel && <span className="evidence-cell-label block text-xs font-semibold text-muted-foreground [overflow-wrap:anywhere] sm:hidden">{colLabel}</span>}
                    <span className="evidence-cell-value min-w-0"><InlineText text={cell.text} links={links} /></span>
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

const pipeCells = (line: string) => line.trim().replace(/^\||\|$/g, "").split("|").map((c) => c.trim());

function Prose({ text, links = null }: RichTextProps) {
  const lines = String(text ?? "").replace(/\r/g, "").split("\n"), nodes: React.ReactNode[] = [];
  for (let i = 0; i < lines.length; ) {
    const line = lines[i], start = i;
    if (!line.trim()) { i += 1; continue; }
    const fence = line.match(/^\s*```([^\s]*)/), heading = line.match(/^(#{1,4})\s+(.+)/);
    if (fence) {
      const code: string[] = [];
      for (i += 1; i < lines.length && !/^\s*```/.test(lines[i]); i += 1) code.push(lines[i]);
      if (i < lines.length) i += 1;
      nodes.push(<CodeView key={start} source={code.join("\n")} language={fence[1] || ""} />);
    } else if (heading) {
      const Tag = `h${Math.min(6, heading[1].length + 2)}` as "h3" | "h4" | "h5" | "h6";
      nodes.push(<Tag key={start} className="pb-md-heading m-0 font-semibold leading-snug"><InlineText text={heading[2]} links={links} /></Tag>);
      i += 1;
    } else if (/^\s*([-*_])(?:\s*\1){2,}\s*$/.test(line)) {
      nodes.push(<hr key={start} className="pb-hr my-2 border-0 border-t border-border" />); i += 1;
    } else if (line.includes("|") && /^\s*\|?\s*:?-{3}/.test(lines[i + 1] || "")) {
      const cols = pipeCells(line), rows: string[][] = [];
      for (i += 2; i < lines.length && lines[i].includes("|") && lines[i].trim(); i += 1) rows.push(pipeCells(lines[i]));
      if (normalizeTable(cols, rows)) nodes.push(<TableView key={start} columns={cols} rows={rows} links={links} />);
    } else if (/^\s*(?:[-*+]\s|\d+\.\s)/.test(line)) {
      const ordered = /^\s*\d+\./.test(line), items: string[] = [];
      for (; i < lines.length && (ordered ? /^\s*\d+\.\s/ : /^\s*[-*+]\s/).test(lines[i]); i += 1) {
        items.push(lines[i].replace(/^\s*(?:[-*+]|\d+\.)\s+/, "").replace(/^\[([ x])\]\s/i, (_, mk: string) => (mk.toLowerCase() === "x" ? "✓ " : "○ ")));
      }
      const List = ordered ? "ol" : "ul";
      nodes.push(<List key={start} className={cn("pb-list m-0 flex flex-col gap-1 pl-5", ordered ? "list-decimal" : "list-disc")}>{items.map((it, k) => <li key={k}><InlineText text={it} links={links} /></li>)}</List>);
    } else if (/^\s*>\s?/.test(line)) {
      const q: string[] = [];
      for (; i < lines.length && /^\s*>/.test(lines[i]); i += 1) q.push(lines[i].replace(/^\s*>\s?/, ""));
      nodes.push(<blockquote key={start} className="pb-quote m-0 border-l-2 border-border pl-3 text-muted-foreground"><InlineMultiline text={q.join("\n")} links={links} /></blockquote>);
    } else {
      const para = [line];
      for (i += 1; i < lines.length && lines[i].trim() && !/^(?:#{1,4}\s|\s*```|\s*>\s?|\s*[-*+]\s|\s*\d+\.\s)/.test(lines[i]) && !(lines[i].includes("|") && /^\s*\|?\s*:?-{3}/.test(lines[i + 1] || "")); i += 1) para.push(lines[i]);
      nodes.push(<p key={start} className="m-0"><InlineMultiline text={para.join("\n")} links={links} /></p>);
    }
  }
  return <div className="pb-prose flex min-w-0 flex-col gap-2 text-sm leading-relaxed break-words">{nodes}</div>;
}

function ChartSvg({ block }: { block: PageBlock }) {
  const spec = (block.spec && typeof block.spec === "object" ? block.spec : {}) as Rec;
  const enc = (spec.encoding && typeof spec.encoding === "object" ? spec.encoding : {}) as Record<string, Rec | undefined>;
  const mark = typeof spec.mark === "string" ? spec.mark : spec.mark && typeof spec.mark === "object" ? String((spec.mark as Rec).type ?? "bar") : "bar";
  const kind = Array.isArray(block.data) ? (block.chartType === "line" || block.chartType === "area" ? block.chartType : "bar") : (mark === "area" ? "area" : mark === "line" ? "line" : "bar");
  const xF = String(enc.x?.field ?? "x"), yF = String(enc.y?.field ?? "y"), cF = enc.color?.field ? String(enc.color.field) : undefined;
  const data = Array.isArray(block.data)
    ? asRecs(block.data).map((d) => ({ x: d.x ?? "", y: Number(d.y) || 0, s: d.series != null ? String(d.series) : "value" }))
    : asRecs((spec.data as Rec | undefined)?.values).map((r) => ({ x: typeof r[xF] === "number" ? r[xF] : String(r[xF] ?? ""), y: Number(r[yF]) || 0, s: cF ? String(r[cF] ?? "") : "value" }));
  const xLabel = typeof block.xLabel === "string" ? block.xLabel : typeof enc.x?.title === "string" ? enc.x.title : undefined;
  const yLabel = typeof block.yLabel === "string" ? block.yLabel : typeof enc.y?.title === "string" ? enc.y.title : undefined;
  if (!data.length) return <p className="muted-state text-sm text-muted-foreground">No chart data.</p>;

  const seriesNames = Array.from(new Set(data.map((d) => d.s))), xCats = Array.from(new Set(data.map((d) => String(d.x))));
  const lookup = new Map(data.map((d) => [`${d.s}\0${d.x}`, d.y]));
  const maxVal = Math.max(1, ...data.map((d) => Math.max(0, d.y))), step = Math.pow(10, Math.floor(Math.log10(maxVal))) / 2;
  const niceMax = Math.ceil(maxVal / step) * step;
  const w = 560, h = 240, padL = 48, padR = 18, padT = seriesNames.length > 1 ? 30 : 16, padB = xLabel ? 44 : 30;
  const plotW = w - padL - padR, plotH = h - padT - padB, stride = Math.max(1, Math.ceil(xCats.length / 8));
  const slotW = plotW / xCats.length, groupW = Math.min(slotW * 0.72, 64 * seriesNames.length), barW = Math.max(6, groupW / seriesNames.length - 2);
  const xPos = (ci: number) => (kind === "bar" ? padL + ci * slotW + slotW / 2 : xCats.length === 1 ? padL + plotW / 2 : padL + (ci / (xCats.length - 1)) * plotW);
  const yAt = (v: number) => padT + plotH - (Math.max(0, v) / niceMax) * plotH;

  return (
    <svg className="pb-svg-chart block h-auto w-full max-w-full rounded-lg border border-border bg-card" viewBox={`0 0 ${w} ${h}`} role="img" aria-label={nonEmptyText(block.title) || nonEmptyText(block.caption) || "Chart"}>
      {seriesNames.length > 1 && seriesNames.map((ser, i) => (
        <g key={ser}>
          <rect x={padL + i * 110} y={8} width={10} height={10} rx={2} fill={PALETTE[i % PALETTE.length]} />
          <text x={padL + i * 110 + 14} y={17} fontSize={10.5} fill="var(--foreground)">{ser}</text>
        </g>
      ))}
      {[0, 1, 2, 3, 4].map((i) => {
        const v = (niceMax * i) / 4, y = yAt(v);
        return (
          <g key={i}>
            <line x1={padL} y1={y} x2={w - padR} y2={y} stroke="var(--border)" strokeOpacity={0.8} />
            <text x={padL - 8} y={y + 4} textAnchor="end" fontSize={10} fill="var(--muted-foreground)">{Number.isInteger(v) ? String(v) : v.toFixed(1)}</text>
          </g>
        );
      })}
      <line x1={padL} y1={padT + plotH} x2={w - padR} y2={padT + plotH} stroke="var(--border)" />
      {xCats.map((cat, ci) => (ci % stride === 0 || (kind !== "bar" && ci === xCats.length - 1)) ? (
        <text key={cat} x={xPos(ci)} y={h - (xLabel ? 22 : 10)} textAnchor="middle" fontSize={10} fill="var(--muted-foreground)">{trunc(cat, 12)}</text>
      ) : null)}
      {kind === "bar" ? xCats.map((cat, ci) => (
        <g key={cat}>{seriesNames.map((ser, si) => {
          const val = lookup.get(`${ser}\0${cat}`);
          if (val === undefined) return null;
          const bh = (Math.max(0, val) / niceMax) * plotH;
          return <rect key={ser} x={xPos(ci) - groupW / 2 + si * (barW + 2)} y={padT + plotH - bh} width={barW} height={bh} rx={3} fill={PALETTE[si % PALETTE.length]}><title>{`${cat}: ${val}`}</title></rect>;
        })}</g>
      )) : seriesNames.map((ser, si) => {
        const color = PALETTE[si % PALETTE.length];
        const pts = xCats.flatMap((cat, ci) => { const v = lookup.get(`${ser}\0${cat}`); return v !== undefined ? [{ x: xPos(ci), y: yAt(v), cat, v }] : []; });
        if (!pts.length) return null;
        const linePath = pts.map((p, i) => `${i === 0 ? "M" : "L"}${p.x},${p.y}`).join(" ");
        return (
          <g key={ser}>
            {kind === "area" && <path d={`${linePath} L${pts[pts.length - 1].x},${padT + plotH} L${pts[0].x},${padT + plotH} Z`} fill={color} fillOpacity={0.14} />}
            <path d={linePath} fill="none" stroke={color} strokeWidth={2.2} strokeLinejoin="round" strokeLinecap="round" />
            {pts.map((p, k) => <circle key={k} cx={p.x} cy={p.y} r={3.2} fill={color}><title>{`${p.cat}: ${p.v}`}</title></circle>)}
          </g>
        );
      })}
      {xLabel && <text x={padL + plotW / 2} y={h - 4} textAnchor="middle" fontSize={10.5} fill="var(--muted-foreground)">{xLabel}</text>}
      {yLabel && <text x={12} y={padT + plotH / 2} textAnchor="middle" fontSize={10.5} fill="var(--muted-foreground)" transform={`rotate(-90 12 ${padT + plotH / 2})`}>{yLabel}</text>}
    </svg>
  );
}

function cleanFlowLabel(raw: string): string {
  let t = raw.trim();
  if (t.length >= 2 && ((t[0] === '"' && t.endsWith('"')) || (t[0] === "'" && t.endsWith("'")))) t = t.slice(1, -1).replace(/\\(["'])/g, "$1");
  if (t.length >= 2 && t[0] === "`" && t.endsWith("`")) t = t.slice(1, -1);
  return t.replace(/<br\s*\/?>|\\n/gi, "\n").replace(/#quot;/gi, '"').replace(/#amp;/gi, "&").replace(/#lt;/gi, "<").replace(/#gt;/gi, ">").replace(/#39;/gi, "'").trim();
}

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
  while (i < s.length && (/[A-Za-z0-9_]/.test(s[i]) || ((s[i] === "-" && s[i - 1] !== "-" || s[i] === ".") && i + 1 < s.length && /[A-Za-z0-9_]/.test(s[i + 1])))) i += 1;
  const id = s.slice(id0, i);
  let label = "", shape: GraphNode["shape"];
  for (const [open, closes, sh] of FLOW_SHAPES) {
    if (!s.startsWith(open, i)) continue;
    let j = i + open.length, inQ = false, depth = 0;
    const nest = open.length === 1 && open !== ">" ? open : "";
    for (; j < s.length; j += 1) {
      if (s[j] === '"' && s[j - 1] !== "\\") { inQ = !inQ; continue; }
      if (inQ) continue;
      if (depth === 0) {
        const hit = closes.find((c) => s.startsWith(c, j));
        if (hit) { label = cleanFlowLabel(s.slice(i + open.length, j)); shape = sh; i = j + hit.length; break; }
      }
      if (nest && s[j] === nest) depth += 1;
      else if (nest && s[j] === closes[0] && depth > 0) depth -= 1;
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
      for (let i = 0; i < word.length; i += max) {
        const chunk = word.slice(i, i + max);
        if (i + max < word.length) out.push(chunk);
        else cur = chunk;
      }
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

function parseSimpleFlow(format: "mermaid" | "dot", source: string) {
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
    return nodes.size && edges.length ? { direction, nodes: Array.from(nodes.values()), edges, groups: null, inlineGroups: undefined as GraphGroup[] | undefined } : null;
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
      const subRef = (!nodes.has(e.from) && declaredSubs.has(e.from)) || (!nodes.has(e.to) && declaredSubs.has(e.to));
      if (subRef) { if (e.invisible) subOrder.push({ from: e.from, to: e.to }); continue; }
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

function DirectedGraphSvg({ nodes, edges, ariaLabel, direction = "LR", groups, activeNodes, activeEdges }: {
  nodes: GraphNode[]; edges: GraphEdge[]; ariaLabel: string; direction?: FlowDir; groups?: readonly GraphGroup[]; activeNodes?: ReadonlySet<string>; activeEdges?: ReadonlySet<string>;
}) {
  const uid = React.useId().replace(/:/g, ""), markerId = `pb-arrow-${uid}`, startMarkerId = `pb-arrow-s-${uid}`;
  const stageRef = React.useRef<HTMLDivElement>(null);
  const [hasMoreScroll, setHasMoreScroll] = React.useState(false);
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
  const gIdx = new Map((groups ?? []).map((g, i) => [g.id, i]));
  const buckets = new Map<number, GraphNode[]>();
  for (const n of nodes) { const c = layer.get(n.id) ?? 0; buckets.set(c, [...(buckets.get(c) ?? []), n]); }
  const keys = Array.from(buckets.keys()).sort((a, b) => (reverse ? b - a : a - b));
  for (const k of keys) buckets.get(k)!.sort((a, b) => (gIdx.get(a.group ?? "") ?? 999) - (gIdx.get(b.group ?? "") ?? 999));

  const meta = new Map<string, { w: number; h: number; lines: string[] }>();
  for (const n of nodes) {
    const ls = wrapFlowLines(String(n.label || n.id)), lines = ls.length ? ls : wrapFlowLines(n.id);
    if (!lines.length) lines.push(n.id);
    const w = Math.max(148, Math.min(220, Math.ceil(Math.max(...lines.map((l) => l.length), n.sub ? Math.min(24, n.sub.length) * 0.85 : 0) * 7.5 + 26)));
    const h = Math.max(54, 24 + lines.length * 16 + (n.sub ? 15 : 0) + (n.shape === "diamond" ? 12 : 0));
    meta.set(n.id, { w, h, lines });
  }

  const hasGroups = Boolean(groups?.length && nodes.some((n) => n.group && gIdx.has(n.group)));
  const gapMain = vertical ? 54 : 84, gapCross = 26, gGap = 22, padX = hasGroups ? 34 : 18, padTop = hasGroups ? 44 : 18;
  const pos = new Map<string, { x: number; y: number; w: number; h: number }>();
  const stepGap = (list: GraphNode[], i: number) =>
    gapCross + (list[i - 1].group !== list[i].group && (list[i - 1].group || list[i].group) ? gGap : 0);
  const mainSpan = (k: number) => Math.max(...buckets.get(k)!.map((n) => (vertical ? meta.get(n.id)!.h : meta.get(n.id)!.w)));
  const crossSpan = (k: number) => {
    const list = buckets.get(k)!;
    return list.reduce((a, n, i) => a + (vertical ? meta.get(n.id)!.w : meta.get(n.id)!.h) + (i > 0 ? stepGap(list, i) : 0), 0);
  };
  const crossSpans = keys.map(crossSpan);
  const maxCross = Math.max(vertical ? 148 : 54, ...crossSpans);
  let mainPos = vertical ? padTop : padX;
  keys.forEach((k, li) => {
    const list = buckets.get(k)!, mSize = mainSpan(k);
    let cPos = (vertical ? padX : padTop) + (maxCross - crossSpans[li]) / 2;
    list.forEach((n, ci) => {
      if (ci > 0) cPos += stepGap(list, ci);
      const m = meta.get(n.id)!;
      pos.set(
        n.id,
        vertical
          ? { x: cPos, y: mainPos + (mSize - m.h) / 2, w: m.w, h: m.h }
          : { x: mainPos + (mSize - m.w) / 2, y: cPos, w: m.w, h: m.h },
      );
      cPos += vertical ? m.w : m.h;
    });
    mainPos += mSize + gapMain;
  });

  const gBoxes: Array<{ g: GraphGroup; x: number; y: number; w: number; h: number }> = [];
  if (hasGroups && groups) {
    const byId = new Map<string, { x: number; y: number; w: number; h: number }>();
    for (const g of [...groups].reverse()) {
      let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
      for (const n of nodes) { if (n.group === g.id) { const p = pos.get(n.id)!; x0 = Math.min(x0, p.x); y0 = Math.min(y0, p.y); x1 = Math.max(x1, p.x + p.w); y1 = Math.max(y1, p.y + p.h); } }
      for (const cg of groups) { if (cg.parentId === g.id && byId.has(cg.id)) { const b = byId.get(cg.id)!; x0 = Math.min(x0, b.x); y0 = Math.min(y0, b.y); x1 = Math.max(x1, b.x + b.w); y1 = Math.max(y1, b.y + b.h); } }
      if (x0 < Infinity) { const b = { x: x0 - 14, y: y0 - 26, w: Math.max(x1 - x0 + 28, g.label.length * 7.2 + 24), h: y1 - y0 + 40 }; byId.set(g.id, b); gBoxes.unshift({ g, ...b }); }
    }
  }
  const allRects = [...pos.values(), ...gBoxes];
  const shiftX = Math.max(0, 18 - Math.min(18, ...allRects.map((r) => r.x)));
  const shiftY = Math.max(0, 18 - Math.min(18, ...allRects.map((r) => r.y)));
  const width = Math.max(200, Math.ceil(Math.max(0, ...allRects.map((r) => r.x + r.w)) + shiftX + 18));
  const height = Math.max(90, Math.ceil(Math.max(0, ...allRects.map((r) => r.y + r.h)) + shiftY + 18));

  React.useEffect(() => {
    const el = stageRef.current;
    if (!el) return;
    const update = () => setHasMoreScroll(el.scrollWidth - el.clientWidth > 2 && el.scrollLeft + el.clientWidth < el.scrollWidth - 2);
    update();
    const raf = typeof requestAnimationFrame === "function" ? requestAnimationFrame(update) : 0;
    const ro = typeof ResizeObserver !== "undefined" ? new ResizeObserver(update) : null;
    ro?.observe(el);
    el.addEventListener("scroll", update, { passive: true });
    return () => { if (raf && typeof cancelAnimationFrame === "function") cancelAnimationFrame(raf); ro?.disconnect(); el.removeEventListener("scroll", update); };
  }, [width, height]);

  return (
    <div className="pb-diagram-wrap flex min-w-0 max-w-full flex-col gap-1">
      <div className="relative min-w-0 max-w-full">
        <div ref={stageRef} className={STAGE_CLS} tabIndex={0}>
          <svg className="pb-svg-diagram mx-auto block max-w-none" width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={ariaLabel}>
            <defs>
              <marker id={markerId} viewBox="0 0 10 10" refX={8} refY={5} markerWidth={6} markerHeight={6} orient="auto-start-reverse"><path d="M 0 1 L 10 5 L 0 9 z" fill="var(--muted-foreground)" /></marker>
              <marker id={startMarkerId} viewBox="0 0 10 10" refX={2} refY={5} markerWidth={6} markerHeight={6} orient="auto"><path d="M 10 1 L 0 5 L 10 9 z" fill="var(--muted-foreground)" /></marker>
            </defs>
            <g transform={shiftX || shiftY ? `translate(${shiftX},${shiftY})` : undefined}>
              {gBoxes.map(({ g, x, y, w, h }) => (
                <g key={g.id} className="pb-graph-group" data-group-id={g.id}>
                  <rect x={x} y={y} width={w} height={h} rx={12} fill="var(--secondary)" fillOpacity={0.55} stroke="var(--border)" strokeWidth={1.3} />
                  <text x={x + 12} y={y + 17} fontSize={11.5} fontWeight={600} fill="var(--muted-foreground)">{g.label}</text>
                </g>
              ))}
              {edges.map((e, idx) => {
                if (e.invisible) return null;
                const a = pos.get(e.from), b = pos.get(e.to);
                if (!a || !b) return null;
                let d: string, lx: number, ly: number;
                if (e.from === e.to) {
                  d = `M ${a.x + a.w / 2} ${a.y} C ${a.x + a.w / 2 - 22} ${a.y - 26}, ${a.x + a.w / 2 + 22} ${a.y - 26}, ${a.x + a.w / 2 + 6} ${a.y}`;
                  lx = a.x + a.w / 2; ly = a.y - 18;
                } else if (!vertical) {
                  const fwd = b.x >= a.x, x1 = fwd ? a.x + a.w : a.x, y1 = a.y + a.h / 2, x2 = fwd ? b.x : b.x + b.w, y2 = b.y + b.h / 2, mx = (x1 + x2) / 2;
                  d = `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`; lx = mx; ly = (y1 + y2) / 2 - 6;
                } else {
                  const down = b.y >= a.y, x1 = a.x + a.w / 2, y1 = down ? a.y + a.h : a.y, x2 = b.x + b.w / 2, y2 = down ? b.y : b.y + b.h, my = (y1 + y2) / 2;
                  d = `M ${x1} ${y1} C ${x1} ${my}, ${x2} ${my}, ${x2} ${y2}`; lx = (x1 + x2) / 2; ly = my - 4;
                }
                const lbl = trunc(e.label.replace(/\n+/g, " "), 26), pillW = Math.max(32, lbl.length * 6.4 + 12);
                return (
                  <g key={idx} className={cn("pb-graph-edge", activeEdges?.has(`${e.from}->${e.to}`) && "is-active")} data-from={e.from} data-to={e.to}>
                    <path d={d} fill="none" stroke="var(--muted-foreground)" strokeWidth={e.thick ? 2.5 : 1.6} strokeDasharray={e.dashed ? "5 4" : undefined} markerEnd={e.directed !== false ? `url(#${markerId})` : undefined} markerStart={e.bidir ? `url(#${startMarkerId})` : undefined} />
                    {lbl && <><rect x={lx - pillW / 2} y={ly - 10} width={pillW} height={15} rx={4} fill="var(--card)" /><text x={lx} y={ly + 1} textAnchor="middle" fontSize={10.5} fill="var(--muted-foreground)">{lbl}</text></>}
                  </g>
                );
              })}
              {nodes.map((n) => {
                const p = pos.get(n.id), m = meta.get(n.id);
                if (!p || !m) return null;
                const cx = p.x + p.w / 2, blkH = m.lines.length * 16 + (n.sub ? 15 : 0), y0 = p.y + (p.h - blkH) / 2 + 12;
                return (
                  <g key={n.id} className={cn("pb-graph-node", activeNodes?.has(n.id) && "is-active")} data-node-id={n.id}>
                    {n.shape === "diamond"
                      ? <polygon points={`${cx},${p.y} ${p.x + p.w},${p.y + p.h / 2} ${cx},${p.y + p.h} ${p.x},${p.y + p.h / 2}`} fill="var(--card)" stroke="var(--border)" strokeWidth={1.5} />
                      : <><rect x={p.x} y={p.y} width={p.w} height={p.h} rx={n.shape === "pill" ? p.h / 2 : 10} fill="var(--card)" stroke="var(--border)" strokeWidth={1.5} />{n.shape === "cylinder" && <ellipse cx={cx} cy={p.y + 7} rx={p.w / 2 - 2} ry={5} fill="var(--secondary)" stroke="var(--border)" strokeWidth={1.2} />}</>}
                    <text x={cx} y={y0} textAnchor="middle" fontSize={12.5} fontWeight={600} fill="var(--foreground)">{m.lines.map((ln, li) => <tspan key={li} x={cx} dy={li === 0 ? 0 : 16}>{ln}</tspan>)}</text>
                    {n.sub && <text x={cx} y={y0 + (m.lines.length - 1) * 16 + 16} textAnchor="middle" fontSize={10} fill="var(--muted-foreground)">{trunc(n.sub, 24)}</text>}
                  </g>
                );
              })}
            </g>
          </svg>
        </div>
        {hasMoreScroll && <div className="pb-diagram-scroll-fade pointer-events-none absolute inset-y-px right-px w-8 rounded-r-lg bg-gradient-to-l from-card to-transparent" aria-hidden="true" />}
      </div>
      {hasMoreScroll && <div className="flex justify-end"><span className="pb-diagram-scroll-cue inline-flex items-center rounded-full border border-border bg-secondary px-2 py-0.5 text-[0.6875rem] font-medium text-muted-foreground" aria-hidden="true">Scroll →</span></div>}
    </div>
  );
}

function ArchMapView({ doc, onError }: { doc: ArchDoc; onError: () => void }) {
  const ref = React.useRef<HTMLDivElement>(null), errRef = React.useRef(onError);
  errRef.current = onError;
  React.useEffect(() => {
    const el = ref.current;
    if (!el || !el.isConnected) return;
    try {
      const handle = mountArchMap(el, doc, { key: false, compact: false });
      if (handle.problems.length) { handle.destroy(); errRef.current(); return; }
      return () => handle.destroy();
    } catch { errRef.current(); }
  }, [doc]);
  return <div ref={ref} className="pb-arch-map w-full min-w-0 max-w-full overflow-hidden" data-arch-engine="cc-ui" />;
}

const TabStrip = ({ labels, active, onPick, className, ariaLabel }: { labels: string[]; active: number; onPick: (i: number) => void; className?: string; ariaLabel?: string }) => (
  <div className={cn("flex flex-wrap gap-1.5", className)} role="tablist" aria-label={ariaLabel}>
    {labels.map((lbl, i) => (
      <Button key={i} type="button" role="tab" size="sm" variant={i === active ? "secondary" : "outline"} aria-selected={i === active} className={cn("pb-tab-btn", i === active && "is-active font-semibold")} onClick={() => onPick(i)}>{lbl}</Button>
    ))}
  </div>
);

function ArchView({ doc, fallbackTitle, links }: { doc: Rec; fallbackTitle: string; links: LinkMap | null }) {
  const [archErr, setArchErr] = React.useState(false);
  const validCcUi = React.useMemo(() => validateArchDoc(doc).length === 0, [doc]);
  React.useEffect(() => { setArchErr(false); }, [doc]);
  const [storyIdx, setStoryIdx] = React.useState(0), heading = nonEmptyText(doc.title) || nonEmptyText(doc.name);
  if (validCcUi && !archErr && typeof window !== "undefined") return <ArchMapView doc={doc as unknown as ArchDoc} onError={() => setArchErr(true)} />;
  const nodes: GraphNode[] = asRecs(doc.nodes).filter((n) => typeof n.id === "string")
    .map((n) => ({ id: n.id as string, label: nonEmptyText(n.name) || (n.id as string), sub: nonEmptyText(n.medium) || nonEmptyText(n.role) || nonEmptyText(n.kind) || undefined }));
  const edges: GraphEdge[] = asRecs(doc.edges).filter((e) => typeof e.from === "string" && typeof e.to === "string")
    .map((e) => ({ from: e.from as string, to: e.to as string, label: nonEmptyText(e.label), dashed: e.kind === "copy" || e.kind === "async" }));
  const stories = asRecs(doc.stories).filter((s) => typeof s.label === "string" && Array.isArray(s.steps));
  const active = Math.min(storyIdx, Math.max(0, stories.length - 1)), activeStory = stories[active];
  const steps = asRecs(activeStory?.steps), activeNodes = new Set<string>(), activeEdges = new Set<string>();
  for (const st of steps) {
    if (typeof st.from === "string") activeNodes.add(st.from);
    if (typeof st.to === "string") activeNodes.add(st.to);
    if (typeof st.from === "string" && typeof st.to === "string") activeEdges.add(`${st.from}->${st.to}`);
  }
  const notes = asRecs(doc.notes).filter((n) => Boolean(nonEmptyText(n.text)));
  return (
    <div className="pb-arch flex min-w-0 flex-col gap-2.5">
      {heading && <p className="pb-arch-title m-0 text-[0.9375rem] font-semibold break-words">{heading}</p>}
      {stories.length > 0 && nodes.length > 0 && <TabStrip labels={stories.map((s) => s.label as string)} active={active} onPick={setStoryIdx} className="pb-arch-stories" ariaLabel="Architecture walkthroughs" />}
      {nodes.length > 0 && <DirectedGraphSvg nodes={nodes} edges={edges} ariaLabel={heading || fallbackTitle} activeNodes={activeStory ? activeNodes : undefined} activeEdges={activeStory ? activeEdges : undefined} />}
      {activeStory && nodes.length > 0 && (
        <ol className="pb-arch-steps m-0 flex list-decimal flex-col gap-1 pl-5 text-sm">
          {steps.map((st, i) => <li key={i} className="pb-arch-step data-[tone=bad]:text-destructive" data-tone={st.mark === "risk" ? "bad" : undefined}><InlineText text={String(st.say ?? "")} links={links} /></li>)}
        </ol>
      )}
      {notes.length > 0 && <ul className="pb-list pb-arch-notes m-0 flex list-disc flex-col gap-1 pl-5 text-sm">{notes.map((n, i) => <li key={i}><InlineText text={n.text as string} links={links} /></li>)}</ul>}
    </div>
  );
}

function FoldBlock({ title, sub, blockKind, blockId, className, children }: { title: string; sub?: string; blockKind?: string; blockId?: string; className?: string; children: React.ReactNode }) {
  const [open, setOpen] = React.useState(false);
  return (
    <Collapsible open={open} onOpenChange={setOpen} asChild>
      <details open={open} onToggle={(e) => setOpen(e.currentTarget.open)} className={cn("pb-fold overflow-hidden rounded-lg border border-border bg-secondary open:bg-card", className)} data-block-kind={blockKind} data-block-id={blockId}>
        <CollapsibleTrigger asChild>
          <summary onClick={(e) => { e.preventDefault(); setOpen((w) => !w); }} className={FOLD_SUMMARY_CLS}>
            <span className="pb-fold-head flex min-w-0 flex-col gap-0.5"><strong>{title}</strong>{sub && <span className="pb-fold-sub text-[0.8125rem] text-muted-foreground">{sub}</span>}</span>
            <Badge variant="outline" className="pb-fold-cue gap-1 bg-card text-primary" aria-hidden="true">
              {open ? "Hide" : "Show"}
              <ChevronIcon expanded={open} className="pb-fold-chevron size-3.5" />
            </Badge>
          </summary>
        </CollapsibleTrigger>
        <CollapsibleContent className="pb-fold-body flex flex-col gap-2.5 border-t border-border px-3.5 py-3">{children}</CollapsibleContent>
      </details>
    </Collapsible>
  );
}

const VisualFigure = ({ caption, visual, links, children }: { caption?: unknown; visual?: string; links: LinkMap | null; children: React.ReactNode }) => (
  <figure className="pb-visual m-0 flex min-w-0 max-w-full flex-col gap-1.5" data-visual={visual || undefined}>
    {children}
    {nonEmptyText(caption) && <figcaption className="pb-caption text-[0.8125rem] text-muted-foreground [overflow-wrap:anywhere]"><InlineText text={caption as string} links={links} /></figcaption>}
  </figure>
);

function ImageFigure({ image, links }: { image: Rec; links: LinkMap | null }) {
  const src = resolveSafeImageSrc(image.src);
  if (!src) return <p className="muted-state text-sm text-muted-foreground">Unsupported image source.</p>;
  return <VisualFigure caption={image.caption} links={links}><img className="pb-image block h-auto max-w-full rounded-lg border border-border" src={src} alt={typeof image.alt === "string" ? image.alt : ""} loading="lazy" decoding="async" /></VisualFigure>;
}

function StoryStepper({ beats, links }: { beats: Array<{ label: string; text: string }>; links: LinkMap | null }) {
  const [idx, setIdx] = React.useState(0), active = Math.min(Math.max(0, idx), beats.length - 1);
  return (
    <div className="pb-story-stepper flex min-w-0 flex-col gap-2.5">
      <nav className="pb-step-nav flex flex-wrap gap-1.5" aria-label="Story steps">
        {beats.map((b, i) => (
          <Button key={i} type="button" size="sm" variant={i === active ? "secondary" : "outline"} aria-current={i === active ? "step" : "false"} className={cn("pb-step-btn", i === active && "is-active font-semibold")} onClick={() => setIdx(i)}>
            <span className="pb-step-n inline-flex size-5 items-center justify-center rounded-full bg-muted text-xs">{i + 1}</span><span>{b.label}</span>
          </Button>
        ))}
      </nav>
      <div className="pb-step-body"><Prose text={beats[active].text} links={links} /></div>
      <div className="pb-step-foot flex items-center gap-2">
        <Button type="button" variant="outline" size="sm" disabled={active === 0} onClick={() => setIdx(active - 1)}>Back</Button>
        {active < beats.length - 1 && <Button type="button" variant="outline" size="sm" onClick={() => setIdx(active + 1)}>{`Next: ${beats[active + 1].label}`}</Button>}
      </div>
    </div>
  );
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

const normEq = (a: unknown, b: unknown) => {
  const l = nonEmptyText(a).replace(/\s+/g, " ").toLowerCase(), r = nonEmptyText(b).replace(/\s+/g, " ").toLowerCase();
  return Boolean(l && r && l === r);
};

function checkTone(state: string): Tone {
  const s = state.toLowerCase();
  if (/^(?:success|pass|passed|green|ok|skipped|neutral)$/.test(s)) return "good";
  if (/^(?:failure|fail|failed|error|red|bad|timed_out|action_required|cancelled|canceled)$/.test(s)) return "bad";
  return /^(?:pending|queued|in_progress|running|working|waiting|expected)$/.test(s) ? "warn" : "plain";
}

export function normalizeChangeDetail(raw: unknown): ChangeDetail | null {
  if (!isRecord(raw)) return null;
  const sec = isRecord(raw.sections) ? raw.sections : null;
  const sections: ChangeDetailSections = {};
  if (sec) {
    if (nonEmptyText(sec.title)) sections.title = nonEmptyText(sec.title);
    if (nonEmptyText(sec.description)) sections.description = nonEmptyText(sec.description);
    for (const [k] of CHANGE_SECTIONS) {
      const v = nonEmptyText(sec[k]);
      if (v) sections[k] = v;
    }
  }
  const checks: Record<string, string> = {};
  if (isRecord(raw.checks)) {
    for (const [k, v] of Object.entries(raw.checks)) {
      const name = nonEmptyText(k), st = typeof v === "string" ? v.trim() : "";
      if (name && st) checks[name] = st;
    }
  }
  const files = Array.isArray(raw.files) ? raw.files.map(nonEmptyText).filter(Boolean) : [];
  return {
    title: nonEmptyText(raw.title),
    body: nonEmptyText(raw.body),
    sections,
    files,
    checks,
    base: nonEmptyText(raw.base),
    branch: nonEmptyText(raw.branch),
    url: nonEmptyText(raw.url),
    recommended: nonEmptyText(raw.recommended) || null,
    reason: nonEmptyText(raw.reason) || null,
  };
}

export function ChangeDetailView({
  changeId, detail, showChangeId = true, outerTitle = null, outerRecommended = null, outerReason = null, links = null,
}: {
  changeId?: string | null; detail: ChangeDetail | null; showChangeId?: boolean;
  outerTitle?: string | null; outerRecommended?: string | null; outerReason?: string | null; links?: LinkMap | null;
}) {
  const cid = nonEmptyText(changeId);
  if (!detail) {
    return (
      <Card className="change-detail gap-2 p-3 shadow-none" data-change-id={cid || undefined} data-change-detail="unavailable">
        {showChangeId && cid && (
          <div className="change-detail-head flex flex-wrap items-center gap-2">
            <code className="change-detail-id rounded-sm border border-border bg-secondary px-1.5 py-0.5 font-mono text-xs font-semibold text-foreground">{cid}</code>
          </div>
        )}
        <p className="muted-state change-detail-unavailable m-0 text-sm text-muted-foreground">Change details unavailable.</p>
      </Card>
    );
  }
  const title = nonEmptyText(detail.sections?.title) || nonEmptyText(detail.title);
  const showTitle = Boolean(title) && !normEq(title, outerTitle) && (!showChangeId || !normEq(title, cid));
  const description = nonEmptyText(detail.sections?.description) || nonEmptyText(detail.body);
  const normDesc = description.replace(/\s+/g, " ").toLowerCase();
  const extraSections = CHANGE_SECTIONS.flatMap(([k, label]) => {
    const text = nonEmptyText(detail.sections?.[k]);
    return text && !normDesc.includes(text.replace(/\s+/g, " ").toLowerCase()) ? [{ key: k, label, text }] : [];
  });
  const branch = nonEmptyText(detail.branch), base = nonEmptyText(detail.base);
  const safeUrl = resolveSafeHref(detail.url);
  const checks = isRecord(detail.checks) ? Object.entries(detail.checks).filter(([k, v]) => nonEmptyText(k) && typeof v === "string" && v.trim()) : [];
  const passedCount = checks.filter(([, v]) => checkTone(v) === "good").length;
  const failedCount = checks.filter(([, v]) => checkTone(v) === "bad").length;
  const files = Array.isArray(detail.files) ? detail.files.map(nonEmptyText).filter(Boolean) : [];
  const rec = nonEmptyText(detail.recommended), reason = nonEmptyText(detail.reason);
  const recMatches = !rec || normEq(rec, outerRecommended);
  const reasonMatches = !reason || normEq(reason, outerReason);
  const showRecBox = Boolean((rec || reason) && !(recMatches && reasonMatches));
  const pv = (t: Tone) => (t === "good" ? "ok" : t === "warn" ? "waiting" : t === "bad" ? "destructive" : "secondary");
  const fileList = (
    <ul className="change-detail-file-list m-0 flex list-none flex-col gap-1 p-0">
      {files.map((f, i) => <li key={i} className="change-detail-file font-mono text-xs text-foreground [overflow-wrap:anywhere]">{f}</li>)}
    </ul>
  );

  const showHead = Boolean((showChangeId && cid) || showTitle);
  const showMeta = Boolean(branch || base || safeUrl);
  if (!showHead && !showMeta && !showRecBox && !description && !extraSections.length && !checks.length && !files.length) return null;

  return (
    <Card className="change-detail w-full min-w-0 gap-2.5 p-3 shadow-none" data-change-id={cid || undefined} data-change-detail="ready">
      {showHead && (
        <div className="change-detail-head flex min-w-0 flex-wrap items-baseline gap-2">
          {showChangeId && cid && <code className="change-detail-id shrink-0 rounded-sm border border-border bg-secondary px-1.5 py-0.5 font-mono text-xs font-semibold text-foreground">{cid}</code>}
          {showTitle && <p className="change-detail-title m-0 min-w-0 flex-1 text-sm font-semibold leading-snug text-foreground [overflow-wrap:anywhere]">{title}</p>}
        </div>
      )}
      {showMeta && (
        <div className="change-detail-meta flex min-w-0 flex-wrap items-center gap-x-2.5 gap-y-1 text-xs text-muted-foreground">
          {(branch || base) && (
            <span className="change-detail-refs inline-flex min-w-0 flex-wrap items-center gap-1 [overflow-wrap:anywhere]">
              {branch && <code className="rounded-sm bg-secondary px-1.5 py-0.5 font-mono text-foreground [overflow-wrap:anywhere]">{branch}</code>}
              {branch && base && <span aria-hidden="true">→</span>}
              {base && <code className="rounded-sm bg-secondary px-1.5 py-0.5 font-mono text-foreground [overflow-wrap:anywhere]">{base}</code>}
            </span>
          )}
          {safeUrl && <a className={`change-detail-url ${LINK_CLS} font-medium`} href={safeUrl} target="_blank" rel="noopener noreferrer">View pull request</a>}
        </div>
      )}
      {showRecBox && (
        <div className={`change-detail-recommendation flex flex-col gap-0.5 rounded-lg border px-2.5 py-1.5 ${TONE_BOX.info}`}>
          <div className="flex flex-wrap items-center gap-2">
            <Badge variant="outline" className="badge badge-recommended">Recommended</Badge>
            {rec && <span className="text-sm font-semibold">{rec}</span>}
          </div>
          {reason && <p className="m-0 text-sm leading-snug [overflow-wrap:anywhere]"><InlineMultiline text={reason} links={links} /></p>}
        </div>
      )}
      {description && <div className="change-detail-body min-w-0"><Prose text={description} links={links} /></div>}
      {extraSections.map((s) => (
        <div key={s.key} className="change-detail-section flex min-w-0 flex-col gap-0.5" data-section={s.key}>
          <span className={EYEBROW_CLS}>{s.label}</span>
          <Prose text={s.text} links={links} />
        </div>
      ))}
      {checks.length > 0 && (
        <div className="change-detail-checks flex min-w-0 flex-col gap-1.5">
          <span className={EYEBROW_CLS}>
            {`Checks (${passedCount}/${checks.length} passed${failedCount > 0 ? `, ${failedCount} failed` : ""})`}
          </span>
          <ul className="change-detail-check-list m-0 flex list-none flex-wrap gap-1.5 p-0">
            {checks.map(([name, st]) => {
              const t = checkTone(st);
              return (
                <li key={name} className="change-detail-check inline-flex max-w-full items-center gap-1.5 rounded-md border border-border bg-secondary px-2 py-0.5 text-xs" data-check-name={name} data-tone={t}>
                  <span className="font-medium text-foreground [overflow-wrap:anywhere]">{name}</span>
                  <Badge variant={pv(t)} className="badge px-1.5 py-0 text-[0.6875rem]" data-tone={t}>{st}</Badge>
                </li>
              );
            })}
          </ul>
        </div>
      )}
      {files.length > 0 && (
        files.length > 8 ? (
          <FoldBlock className="change-detail-files" title={`Files changed (${files.length})`}>{fileList}</FoldBlock>
        ) : (
          <div className="change-detail-files flex min-w-0 flex-col gap-1">
            <span className={EYEBROW_CLS}>{`Files changed (${files.length})`}</span>
            {fileList}
          </div>
        )
      )}
    </Card>
  );
}

function renderInnerNode(rawBlock: PageBlock, links: LinkMap | null, renderCustom?: BlocksProps["renderCustom"], changeContext?: ChangeRenderContext | null): React.ReactNode | null {
  const block = rawBlock.kind === "visual" ? { ...rawBlock, ...normalizeVisualBlock(rawBlock) } : rawBlock;
  switch (block.kind) {
    case "change": {
      const cid = nonEmptyText(block.change), detail = normalizeChangeDetail(block.change_detail);
      if (!cid && !detail) return null;
      return (
        <ChangeDetailView
          changeId={cid}
          detail={detail}
          showChangeId
          outerTitle={changeContext?.title}
          outerRecommended={changeContext?.recommended}
          outerReason={changeContext?.reason}
          links={links}
        />
      );
    }
    case "text": return nonEmptyText(block.text) ? <Prose text={block.text} links={links} /> : null;
    case "options": {
      const opts = Array.isArray(block.options) ? block.options.filter((o) => o && typeof o === "object" && nonEmptyText(o.label)) : [];
      const rec = nonEmptyText(block.recommended), reason = nonEmptyText(block.reason);
      if (!opts.length && !rec && !reason) return null;
      return (
        <div className="pb-readonly-options flex min-w-0 flex-col gap-2" data-readonly-options="true">
          {(rec || reason) && (
            <div className={cn("pb-readonly-options-rec flex flex-col gap-0.5 rounded-lg border px-2.5 py-1.5", TONE_BOX.info)}>
              <div className="flex flex-wrap items-center gap-2">
                <Badge variant="outline" className="badge badge-recommended">Recommended</Badge>
                {rec && <span className="text-sm font-semibold">{rec}</span>}
              </div>
              {reason && <p className="m-0 text-sm leading-snug [overflow-wrap:anywhere]"><InlineMultiline text={reason} links={links} /></p>}
            </div>
          )}
          {opts.length > 0 && (
            <ul className="pb-readonly-options-list m-0 flex list-none flex-col gap-1.5 p-0">
              {opts.map((opt, i) => {
                const label = nonEmptyText(opt.label), detail = nonEmptyText(opt.detail), cost = nonEmptyText(opt.cost);
                const isRec = Boolean(rec && label === rec);
                return (
                  <li key={i} className={cn("pb-readonly-option flex flex-col gap-0.5 rounded-md border border-border bg-secondary px-3 py-2 text-sm", isRec && "border-primary/50")} data-recommended={isRec ? "true" : undefined}>
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-semibold text-foreground [overflow-wrap:anywhere]">{label}</span>
                      {isRec && <Badge variant="outline" className="badge badge-recommended">Recommended</Badge>}
                    </div>
                    {detail && <div className="text-muted-foreground"><InlineMultiline text={detail} links={links} /></div>}
                    {cost && <p className="m-0 text-xs font-medium text-muted-foreground [overflow-wrap:anywhere]">Cost: <InlineText text={cost} links={links} /></p>}
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      );
    }
    case "links": {
      const items = asRecs(Array.isArray(block.items) ? block.items : block.links).flatMap((it, i) => {
        const href = !it.href && !it.url && typeof it.target === "string" ? resolveLinkTarget(it.target, links) : resolveSafeHref(it.href || it.url || "");
        const label = nonEmptyText(it.label) || nonEmptyText(it.title) || (href ? urlLabel(href) : "");
        if (!label) return [];
        const note = nonEmptyText(it.note) || nonEmptyText(it.description);
        return [<li key={i} className="pb-links-item flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-sm">{href ? <SafeLink href={href} label={label} /> : <span>{label}</span>}{note && <span className="pb-links-note text-xs text-muted-foreground"><InlineText text={note} links={links} /></span>}</li>];
      });
      return items.length ? <ul className="pb-links-list m-0 flex list-none flex-col gap-1.5 p-0">{items}</ul> : null;
    }
    case "table": return normalizeTable(block.columns, block.rows) ? <TableView columns={block.columns} rows={block.rows} label={nonEmptyText(block.title) || "Decision detail table"} links={links} /> : null;
    case "story": {
      const beats = asRecs(block.beats).filter((b): b is { label: string; text: string } => typeof b.label === "string" && typeof b.text === "string");
      if (beats.length) return <StoryStepper beats={beats} links={links} />;
      const happened = nonEmptyText(block.happened), matters = nonEmptyText(block.matters);
      if (!happened && !matters) return null;
      const rulings = Array.isArray(block.rulings) ? block.rulings.filter((r): r is string => typeof r === "string" && r.trim().length > 0) : [];
      return (
        <Card className="pb-story-doc gap-1! px-2.5! py-1.5! shadow-none sm:gap-1.5! sm:px-3! sm:py-2!">
          {happened && <div className="pb-story-beat block text-[0.84375rem] leading-[1.34] sm:text-sm sm:leading-[1.4]"><span className={`${EYEBROW_CLS} mr-1.5 inline`}>What happened</span><InlineMultiline text={happened} links={links} /></div>}
          {matters && <div className="pb-story-beat pb-story-matters block border-t border-border pt-1 text-[0.84375rem] leading-[1.34] sm:pt-1.5 sm:text-sm sm:leading-[1.4]"><span className={`${EYEBROW_CLS} mr-1.5 inline`}>Why it matters</span><InlineMultiline text={matters} links={links} /></div>}
          {rulings.length > 0 && <FoldBlock title={`Your standing words (${rulings.length})`}>{rulings.map((r, i) => <blockquote key={i} className="pb-quote m-0 border-l-2 border-border pl-3 text-sm text-muted-foreground"><InlineMultiline text={r} links={links} /></blockquote>)}</FoldBlock>}
        </Card>
      );
    }
    case "callout": {
      if (!nonEmptyText(block.text)) return null;
      const tone = normalizeTone(block.tone);
      return (
        <div className={cn("pb-callout flex flex-col gap-1 rounded-lg border px-3.5 py-2.5", TONE_BOX[tone])} data-tone={tone}>
          {nonEmptyText(block.title) && <strong className="pb-callout-title text-sm font-semibold">{block.title}</strong>}
          <Prose text={block.text} links={links} />
        </div>
      );
    }
    case "risk": {
      if (!nonEmptyText(block.text)) return null;
      const tone: Tone = block.tone === "bad" ? "bad" : "warn";
      return (
        <div className={cn("pb-risk flex items-start gap-2.5 rounded-lg border px-3.5 py-2.5", TONE_BOX[tone])} data-tone={tone}>
          <span className="pb-risk-mark mt-0.5 inline-flex size-5 shrink-0 items-center justify-center rounded-full border border-current text-xs font-bold" aria-hidden="true">!</span>
          <div className="pb-risk-body flex min-w-0 flex-col gap-1">
            <strong className="text-sm font-semibold">{nonEmptyText(block.title) || "Risk to weigh"}</strong>
            <Prose text={block.text} links={links} />
          </div>
        </div>
      );
    }
    case "compare": {
      const opts = asRecs(block.options);
      if (!opts.length) return null;
      const grid = (
        <div className="pb-compare-grid grid grid-cols-1 gap-2.5 sm:grid-cols-2">
          {opts.map((opt, i) => (
            <Card key={i} className={cn("pb-compare-card gap-2 p-3 shadow-none", Boolean(opt.recommended) && "border-primary/50 bg-secondary/50")} data-recommended={opt.recommended ? "true" : undefined}>
              <header className="pb-compare-header flex flex-wrap items-center justify-between gap-2">
                <strong className="text-sm font-semibold">{nonEmptyText(opt.title) || nonEmptyText(opt.name) || "Option"}</strong>
                {Boolean(opt.recommended) && <Badge className="badge badge-recommended">Recommended</Badge>}
              </header>
              {nonEmptyText(opt.consequence) && <p className="pb-compare-text m-0 text-sm text-muted-foreground"><InlineText text={opt.consequence as string} links={links} /></p>}
              {typeof opt.code === "string" && opt.code.trim() && <CodeView source={opt.code} language={typeof opt.language === "string" ? opt.language : ""} />}
              {Array.isArray(opt.points) && opt.points.length > 0 && (
                <ul className="pb-compare-pts m-0 flex list-disc flex-col gap-1 pl-4 text-sm">
                  {opt.points.flatMap((pt, pi) => {
                    if (typeof pt !== "string" || !pt.trim()) return [];
                    const m = pt.match(/^([+-])\s+/);
                    return [<li key={pi} className={m ? (m[1] === "+" ? "pb-pt-plus marker:text-emerald-600" : "pb-pt-minus marker:text-destructive") : undefined}><InlineText text={m ? pt.slice(m[0].length) : pt} links={links} /></li>];
                  })}
                </ul>
              )}
            </Card>
          ))}
        </div>
      );
      return nonEmptyText(block.caption) ? <VisualFigure caption={block.caption} visual="compare" links={links}>{grid}</VisualFigure> : grid;
    }
    case "before_after": {
      if (block.before == null && block.after == null) return null;
      const side = (s: unknown, fb: string, after: boolean) => (
        <Card className={cn("pb-ba-side gap-2 p-3 shadow-none", after && "pb-ba-after border-primary/40")}>
          <span className={EYEBROW_CLS}>{s && typeof s === "object" ? nonEmptyText((s as Rec).label) || fb : fb}</span>
          {typeof s === "string" ? <Prose text={s} links={links} /> : s && typeof s === "object" ? <ImageFigure image={s as Rec} links={links} /> : null}
        </Card>
      );
      const pair = <div className="pb-ba grid grid-cols-1 gap-2.5 sm:grid-cols-2">{side(block.before, "Before", false)}{side(block.after, "After", true)}</div>;
      return nonEmptyText(block.caption) ? <VisualFigure caption={block.caption} visual="before_after" links={links}>{pair}</VisualFigure> : pair;
    }
    case "status": {
      const pv = (t: Tone) => (t === "warn" ? "waiting" : t === "bad" ? "destructive" : "secondary");
      const items = asRecs(block.items);
      if (items.length) {
        return (
          <ul className="pb-status-list m-0 flex list-none flex-col gap-2 p-0">
            {items.map((it, i) => {
              const t = statusTone(it.state);
              return (
                <li key={i} className="pb-status-item flex items-start gap-2 text-sm" data-tone={t}>
                  <Badge variant={pv(t)} className="badge pb-status-pill" data-tone={t}>{nonEmptyText(it.state) || "status"}</Badge>
                  <div className="pb-status-body flex min-w-0 flex-wrap gap-1.5">
                    {nonEmptyText(it.label) && <strong><InlineText text={it.label as string} links={links} /></strong>}
                    {nonEmptyText(it.text) && <span><InlineText text={it.text as string} links={links} /></span>}
                  </div>
                </li>
              );
            })}
          </ul>
        );
      }
      const st = nonEmptyText(block.status), ch = nonEmptyText(block.changed), nx = nonEmptyText(block.next);
      const why = nonEmptyText(block.why), pt = nonEmptyText(block.text), state = nonEmptyText(block.state);
      if (st || ch || nx) {
        const tone = nonEmptyText(block.tone) ? normalizeTone(block.tone) : statusTone(state || st);
        const rows = [["Status", st, "glance-status"], ["What changed", ch, "glance-changed"], ["Next", nx ? (why ? `${nx} — ${why}` : nx) : "", "glance-next"], ["Note", pt && pt !== st && pt !== nx ? pt : "", "glance-note"]].filter(([, txt]) => Boolean(txt));
        return (
          <Card className={cn("pb-glance gap-1! px-2.5! py-1.5! shadow-none sm:grid sm:grid-cols-[repeat(auto-fit,minmax(14rem,1fr))] sm:gap-x-3.5! sm:px-3! sm:py-2!", TONE_BOX[tone])} data-tone={tone}>
            {rows.map(([l, txt, cls]) => <div key={cls} className={cn("decision-glance-row block text-[0.84375rem] leading-[1.34] sm:text-sm sm:leading-[1.38]", cls)}><span className={`${EYEBROW_CLS} mr-1.5 inline`}>{l}</span><InlineText text={txt} links={links} /></div>)}
          </Card>
        );
      }
      if (!state && !pt) return null;
      const lbl = state || "waiting", tone = statusTone(lbl);
      return <p className="pb-status-line m-0 flex flex-wrap items-center gap-2 text-sm" data-tone={tone}><Badge variant={pv(tone)} className="badge pb-status-pill" data-tone={tone}>{lbl}</Badge>{pt && <span><InlineText text={pt} links={links} /></span>}</p>;
    }
    case "chart": return <VisualFigure caption={block.caption} visual="chart" links={links}><ChartSvg block={block} /></VisualFigure>;
    case "diagram": {
      if (block.arch && typeof block.arch === "object") {
        return <VisualFigure caption={block.caption} visual="arch" links={links}><ArchView doc={block.arch as Rec} fallbackTitle={nonEmptyText(block.title) || "Architecture diagram"} links={links} /></VisualFigure>;
      }
      const fmt: "mermaid" | "dot" = block.format === "dot" ? "dot" : "mermaid", src = typeof block.source === "string" ? block.source : "", parsed = parseSimpleFlow(fmt, src);
      if (parsed?.groups) {
        return (
          <VisualFigure caption={block.caption} visual={fmt} links={links}>
            <div className="pb-diagram-groups flex min-w-0 flex-col gap-3">
              {parsed.groups.map((g, i) => (
                <div key={i} className="pb-diagram-group flex min-w-0 flex-col gap-1.5">
                  <h4 className="pb-diagram-group-title m-0 text-sm font-semibold text-foreground [overflow-wrap:anywhere]">{g.title}</h4>
                  <DirectedGraphSvg nodes={g.nodes} edges={g.edges} direction={parsed.direction} ariaLabel={g.title} />
                </div>
              ))}
            </div>
          </VisualFigure>
        );
      }
      if (parsed) return <VisualFigure caption={block.caption} visual={fmt} links={links}><DirectedGraphSvg nodes={parsed.nodes} edges={parsed.edges} direction={parsed.direction} groups={parsed.inlineGroups} ariaLabel={nonEmptyText(block.title) || nonEmptyText(block.caption) || `${fmt} diagram`} /></VisualFigure>;
      return <VisualFigure caption={block.caption} visual={fmt} links={links}><CodeView source={src} language={fmt} /></VisualFigure>;
    }
    case "code": return <VisualFigure caption={block.caption} visual="code" links={links}><CodeView source={block.source || ""} language={typeof block.language === "string" ? block.language : ""} /></VisualFigure>;
    case "image": return <ImageFigure image={block} links={links} />;
    case "custom": {
      const rendered = renderCustom ? renderCustom(block) : null;
      return rendered === null || rendered === undefined || rendered === false ? null : rendered;
    }
    default: return null;
  }
}

function renderBlockCard(block: PageBlock, index: number, bare: boolean, links: LinkMap | null, renderCustom?: BlocksProps["renderCustom"], changeContext?: ChangeRenderContext | null): React.ReactNode | null {
  const inner = renderInnerNode(block, links, renderCustom, changeContext);
  if (inner === null) return null;
  const Tag = bare ? "div" : "section", blockId = typeof block.id === "string" && block.id ? block.id : undefined;
  const cls = bare ? "pb-tab-inner flex min-w-0 flex-col gap-2" : block.kind === "custom" ? "pb-block flex min-w-0 flex-col gap-1" : "pb-block flex min-w-0 flex-col gap-2";
  if (block.kind === "callout" || block.kind === "risk") return <Tag key={blockId ?? index} className={cls} data-block-kind={block.kind} data-block-id={blockId}>{inner}</Tag>;
  const hasIntro = !bare && !block.fold && nonEmptyText(block.text) && block.kind !== "text" && block.kind !== "status";
  return (
    <Tag key={blockId ?? index} className={cls} data-block-kind={block.kind} data-block-id={blockId}>
      {!bare && nonEmptyText(block.title) && <h3 className={TITLE_CLS}>{block.title}</h3>}
      {hasIntro && <p className="pb-block-intro m-0 text-sm leading-relaxed text-muted-foreground break-words"><InlineMultiline text={block.text} links={links} /></p>}
      {inner}
    </Tag>
  );
}

function GroupTabs({ name, members }: { name: string; members: Array<{ label: string; node: React.ReactNode }> }) {
  const [idx, setIdx] = React.useState(0), active = Math.min(idx, members.length - 1);
  return (
    <section className="pb-block pb-tabs flex min-w-0 flex-col gap-2" data-block-kind="group">
      <div className="pb-tabs-head flex flex-wrap items-center justify-between gap-2">
        <h3 className={TITLE_CLS}>{name}</h3>
        <TabStrip labels={members.map((m) => m.label)} active={active} onPick={setIdx} className="pb-tablist" />
      </div>
      <div className="pb-tabpanel" role="tabpanel">{members[active].node}</div>
    </section>
  );
}

export function Blocks({ blocks, links = null, changeContext = null, renderCustom }: BlocksProps) {
  if (!Array.isArray(blocks) || !blocks.length) return null;
  const linkMap = isRecord(links) ? (links as LinkMap) : null, seenGroups = new Set<string>(), out: React.ReactNode[] = [];
  for (let i = 0; i < blocks.length; i += 1) {
    const block = blocks[i];
    if (!block || typeof block !== "object" || typeof block.kind !== "string") continue;
    const groupName = nonEmptyText(block.group);
    if (groupName) {
      if (seenGroups.has(groupName)) continue;
      seenGroups.add(groupName);
      const members = blocks.flatMap((m, mi) => {
        if (!m || typeof m !== "object" || nonEmptyText(m.group) !== groupName) return [];
        const node = renderBlockCard(m, mi, true, linkMap, renderCustom, changeContext);
        return node ? [{ label: nonEmptyText(m.tab) || nonEmptyText(m.title) || m.kind.replace(/_/g, " "), node }] : [];
      });
      if (members.length) out.push(<GroupTabs key={`group-${groupName}`} name={groupName} members={members} />);
      continue;
    }
    if (block.fold === true) {
      const inner = renderBlockCard(block, i, true, linkMap, renderCustom, changeContext);
      if (!inner) continue;
      const sub = nonEmptyText(block.text) && !["text", "callout", "risk", "status"].includes(block.kind) ? (block.text ?? "") : "";
      const id = typeof block.id === "string" && block.id ? block.id : undefined;
      const title = nonEmptyText(block.title) || block.kind.replace(/_/g, " ");
      out.push(<FoldBlock key={id ?? `${i}-${block.kind}-${title}`} className="pb-block" blockKind={block.kind} blockId={id} title={title} sub={sub}>{inner}</FoldBlock>);
      continue;
    }
    const card = renderBlockCard(block, i, false, linkMap, renderCustom, changeContext);
    if (card) out.push(card);
  }
  return <>{out}</>;
}
