import * as React from "react";
import { cn } from "cn";
import {
  archBlockKey, asRecs, CcPageView, CHANGE_SECTIONS, mergeLinkMaps, normalizeTable, normalizeTone,
  normalizeVisualBlock, PageLinkContext, PageLinkProvider, parseLinkedPageId, resolveLinkTarget,
  resolveSafeHref, toCcPageDoc, urlLabel,
  type ChangeDetail, type ChangeDetailSections, type ChangeRenderContext, type LinkMap, type PageBlock, type Tone,
} from "./cc-page";
import { isRecord, nonEmptyText } from "./types";
import { Badge, Button, Card, ChevronIcon, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";

export {
  archBlockKey, mergeLinkMaps, normalizeVisualBlock, PageLinkProvider, parseLinkedPageId, resolveLinkTarget, resolveSafeHref,
  type ChangeDetail, type ChangeDetailSections, type ChangeRenderContext, type LinkMap, type PageBlock, type Tone,
};

export interface RichTextProps { text?: string | null; links?: LinkMap | null; }
export interface BlocksProps {
  blocks?: readonly PageBlock[] | null;
  links?: LinkMap | null;
  changeContext?: ChangeRenderContext | null;
  renderCustom?: (block: PageBlock) => React.ReactNode;
}

const PAGE_LINK_RE = /\{page-dec-([0-9]+)\|([^{}|\r\n]+)\}/g;
const REF_LINK_RE = /\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}/g;
const INLINE_TOKEN_RE =
  /`([^`\n]+)`|\{([^{}|\r\n\s]+)\|([^{}|\r\n]+)\}|<(https?:\/\/[^|>\s]+)\|([^>\r\n]+)>|<(https?:\/\/[^|>\s]+)>|\[([^\]\r\n]+)\]\(([^\s)\r\n]+)\)|(https?:\/\/[^\s<>|]*[^\s<>|.,;:!?)\]'"`])/g;
const EMPHASIS_RE =
  /\*\*([^*\n]+)\*\*|__([^_\n]+)__|(?<=^|[\s(])\*([^*\n]+)\*(?=[\s).,;:!?]|$)|(?<=^|[\s(])_([^_\n]+)_(?=[\s).,;:!?]|$)|~~([^~\n]+)~~/g;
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
const FOLD_SUMMARY_CLS = "pb-fold-summary flex min-h-11 cursor-pointer list-none items-center justify-between gap-3 px-3.5 py-2.5 text-[0.9375rem] select-none hover:bg-accent focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-[-2px] [&::-webkit-details-marker]:hidden";
const CC_PAGE_KINDS = new Set(["diagram", "chart", "compare", "before_after", "code", "image", "video", "options", "links", "callout"]);

function statusTone(status: unknown): Tone {
  const s = String(status ?? "").toLowerCase();
  if (/^(done|merged|live|good|passed|ok)$/.test(s)) return "good";
  if (/^(failed|bad|blocked|error|fail)$/.test(s)) return "bad";
  if (/^(held|waiting|warn|ask)$/.test(s)) return "warn";
  return /^(working|running|info|planned)$/.test(s) ? "info" : "plain";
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

const SafeLink = ({ href, label }: { href: string; label: string }) => {
  const onOpenPage = React.useContext(PageLinkContext);
  const pageId = onOpenPage ? parseLinkedPageId(href) : null;
  return (
    <a
      className={LINK_CLS} href={href} target="_blank" rel="noopener noreferrer"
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
      nodes.push(<pre key={start} className="pb-code m-0 overflow-x-auto rounded-lg border border-border bg-card p-3 font-mono text-xs leading-relaxed whitespace-pre"><code>{code.join("\n")}</code></pre>);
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

const TabStrip = ({ labels, active, onPick, className, ariaLabel }: { labels: string[]; active: number; onPick: (i: number) => void; className?: string; ariaLabel?: string }) => (
  <div className={cn("flex flex-wrap gap-1.5", className)} role="tablist" aria-label={ariaLabel}>
    {labels.map((lbl, i) => (
      <Button key={i} type="button" role="tab" size="sm" variant={i === active ? "secondary" : "outline"} aria-selected={i === active} className={cn("pb-tab-btn", i === active && "is-active font-semibold")} onClick={() => onPick(i)}>{lbl}</Button>
    ))}
  </div>
);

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
  const sec = isRecord(raw.sections) ? raw.sections : null, sections: ChangeDetailSections = {};
  if (sec) {
    if (nonEmptyText(sec.title)) sections.title = nonEmptyText(sec.title);
    if (nonEmptyText(sec.description)) sections.description = nonEmptyText(sec.description);
    for (const [k] of CHANGE_SECTIONS) { const v = nonEmptyText(sec[k]); if (v) sections[k] = v; }
  }
  const checks: Record<string, string> = {};
  if (isRecord(raw.checks)) for (const [k, v] of Object.entries(raw.checks)) if (nonEmptyText(k) && typeof v === "string" && v.trim()) checks[nonEmptyText(k)] = v.trim();
  const files = Array.isArray(raw.files) ? raw.files.map(nonEmptyText).filter(Boolean) : [];
  return {
    title: nonEmptyText(raw.title), body: nonEmptyText(raw.body), sections, files, checks,
    base: nonEmptyText(raw.base), branch: nonEmptyText(raw.branch), url: nonEmptyText(raw.url),
    recommended: nonEmptyText(raw.recommended) || null, reason: nonEmptyText(raw.reason) || null,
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
  const description = nonEmptyText(detail.sections?.description) || nonEmptyText(detail.body), normDesc = description.replace(/\s+/g, " ").toLowerCase();
  const extraSections = CHANGE_SECTIONS.flatMap(([k, label]) => {
    const text = nonEmptyText(detail.sections?.[k]);
    return text && !normDesc.includes(text.replace(/\s+/g, " ").toLowerCase()) ? [{ key: k, label, text }] : [];
  });
  const branch = nonEmptyText(detail.branch), base = nonEmptyText(detail.base), safeUrl = resolveSafeHref(detail.url);
  const checks = isRecord(detail.checks) ? Object.entries(detail.checks).filter(([k, v]) => nonEmptyText(k) && typeof v === "string" && v.trim()) : [];
  const passedCount = checks.filter(([, v]) => checkTone(v) === "good").length, failedCount = checks.filter(([, v]) => checkTone(v) === "bad").length;
  const files = Array.isArray(detail.files) ? detail.files.map(nonEmptyText).filter(Boolean) : [];
  const rec = nonEmptyText(detail.recommended), reason = nonEmptyText(detail.reason);
  const showRecBox = Boolean((rec || reason) && !((!rec || normEq(rec, outerRecommended)) && (!reason || normEq(reason, outerReason))));
  const pv = (t: Tone) => (t === "good" ? "ok" : t === "warn" ? "waiting" : t === "bad" ? "destructive" : "secondary");
  const fileList = (
    <ul className="change-detail-file-list m-0 flex list-none flex-col gap-1 p-0">
      {files.map((f, i) => <li key={i} className="change-detail-file font-mono text-xs text-foreground [overflow-wrap:anywhere]">{f}</li>)}
    </ul>
  );
  const showHead = Boolean((showChangeId && cid) || showTitle), showMeta = Boolean(branch || base || safeUrl);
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
          <span className={EYEBROW_CLS}>{`Checks (${passedCount}/${checks.length} passed${failedCount > 0 ? `, ${failedCount} failed` : ""})`}</span>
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
      {files.length > 0 && (files.length > 8 ? <FoldBlock className="change-detail-files" title={`Files changed (${files.length})`}>{fileList}</FoldBlock> : (
        <div className="change-detail-files flex min-w-0 flex-col gap-1"><span className={EYEBROW_CLS}>{`Files changed (${files.length})`}</span>{fileList}</div>
      ))}
    </Card>
  );
}

const visualKindOf = (b: PageBlock) =>
  b.kind === "diagram" ? (isRecord(b.arch) ? "arch" : b.format === "dot" ? "dot" : "mermaid") : CC_PAGE_KINDS.has(b.kind) ? b.kind : undefined;

function CcPageBlock({ block, links }: { block: PageBlock; links: LinkMap | null }) {
  const keepTitle = block.kind === "callout";
  const keepText = block.kind === "callout" || block.kind === "status" || block.kind === "options";
  const doc = React.useMemo(
    () => toCcPageDoc({
      page_blocks: [{ ...block, ...(keepTitle ? {} : { title: "" }), ...(keepText ? {} : { text: "" }), fold: false, group: undefined }],
      links,
    }),
    [block, links, keepTitle, keepText],
  );
  return doc.blocks.length ? <CcPageView doc={doc} headless deferMount visualKind={visualKindOf(block)} /> : null;
}

function renderInnerNode(block: PageBlock, links: LinkMap | null, renderCustom?: BlocksProps["renderCustom"], changeContext?: ChangeRenderContext | null): React.ReactNode | null {
  if (CC_PAGE_KINDS.has(block.kind) || (block.kind === "story" && Array.isArray(block.beats) && block.beats.length > 0)) {
    return <CcPageBlock block={block} links={links} />;
  }
  switch (block.kind) {
    case "change": {
      const cid = nonEmptyText(block.change), detail = normalizeChangeDetail(block.change_detail);
      return cid || detail ? <ChangeDetailView changeId={cid} detail={detail} showChangeId outerTitle={changeContext?.title} outerRecommended={changeContext?.recommended} outerReason={changeContext?.reason} links={links} /> : null;
    }
    case "text": return nonEmptyText(block.text) ? <Prose text={block.text} links={links} /> : null;
    case "table": return normalizeTable(block.columns, block.rows) ? <TableView columns={block.columns} rows={block.rows} label={nonEmptyText(block.title) || "Decision detail table"} links={links} /> : null;
    case "story": {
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
    case "status": {
      const pv = (t: Tone) => (t === "warn" ? "waiting" : t === "bad" ? "destructive" : "secondary");
      const items = asRecs(block.items);
      if (items.length) return <CcPageBlock block={block} links={links} />;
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
    case "custom": {
      const rendered = renderCustom ? renderCustom(block) : null;
      return rendered === null || rendered === undefined || rendered === false ? null : rendered;
    }
    default: return null;
  }
}

function renderBlockCard(rawBlock: PageBlock, norm: PageBlock, index: number, bare: boolean, links: LinkMap | null, renderCustom?: BlocksProps["renderCustom"], changeContext?: ChangeRenderContext | null, key?: React.Key): React.ReactNode | null {
  const inner = renderInnerNode(norm, links, renderCustom, changeContext);
  if (inner === null) return null;
  const Tag = bare ? "div" : "section", blockId = typeof rawBlock.id === "string" && rawBlock.id ? rawBlock.id : undefined;
  const cls = bare ? "pb-tab-inner flex min-w-0 flex-col gap-2" : rawBlock.kind === "custom" ? "pb-block flex min-w-0 flex-col gap-1" : "pb-block flex min-w-0 flex-col gap-2";
  const k = key ?? blockId ?? index;
  if (rawBlock.kind === "callout" || rawBlock.kind === "risk") return <Tag key={k} className={cls} data-block-kind={rawBlock.kind} data-block-id={blockId}>{inner}</Tag>;
  const hasIntro = !bare && !rawBlock.fold && nonEmptyText(rawBlock.text) && rawBlock.kind !== "text" && rawBlock.kind !== "status";
  return (
    <Tag key={k} className={cls} data-block-kind={rawBlock.kind} data-block-id={blockId}>
      {!bare && nonEmptyText(rawBlock.title) && <h3 className={TITLE_CLS}>{rawBlock.title}</h3>}
      {hasIntro && <p className="pb-block-intro m-0 text-sm leading-relaxed text-muted-foreground break-words"><InlineMultiline text={rawBlock.text} links={links} /></p>}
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
  const linkMap = isRecord(links) ? (links as LinkMap) : null, seenGroups = new Set<string>(), seenArch = new Map<string, number>(), out: React.ReactNode[] = [];
  const keyFor = (b: PageBlock, fallback: React.Key): React.Key => {
    if (typeof b.id === "string" && b.id) return b.id;
    const ak = archBlockKey(b);
    if (!ak) return fallback;
    const occ = seenArch.get(ak) ?? 0;
    seenArch.set(ak, occ + 1);
    return `arch:${occ}:${ak}`;
  };
  for (let i = 0; i < blocks.length; i += 1) {
    const block = blocks[i];
    if (!block || typeof block !== "object" || typeof block.kind !== "string") continue;
    const groupName = nonEmptyText(block.group);
    if (groupName) {
      if (seenGroups.has(groupName)) continue;
      seenGroups.add(groupName);
      const members = blocks.flatMap((m, mi) => {
        if (!m || typeof m !== "object" || nonEmptyText(m.group) !== groupName) return [];
        const norm = m.kind === "visual" ? { ...m, ...normalizeVisualBlock(m) } : m;
        const node = renderBlockCard(m, norm, mi, true, linkMap, renderCustom, changeContext, keyFor(m, mi));
        return node ? [{ label: nonEmptyText(m.tab) || nonEmptyText(m.title) || m.kind.replace(/_/g, " "), node }] : [];
      });
      if (members.length) out.push(<GroupTabs key={`group-${groupName}`} name={groupName} members={members} />);
      continue;
    }
    const norm = block.kind === "visual" ? { ...block, ...normalizeVisualBlock(block) } : block;
    if (block.fold === true) {
      const inner = renderBlockCard(block, norm, i, true, linkMap, renderCustom, changeContext);
      if (!inner) continue;
      const sub = nonEmptyText(block.text) && !["text", "callout", "risk", "status"].includes(block.kind) ? (block.text ?? "") : "";
      const id = typeof block.id === "string" && block.id ? block.id : undefined;
      const title = nonEmptyText(block.title) || block.kind.replace(/_/g, " ");
      out.push(<FoldBlock key={keyFor(block, `${i}-${block.kind}-${title}`)} className="pb-block" blockKind={block.kind} blockId={id} title={title} sub={sub}>{inner}</FoldBlock>);
      continue;
    }
    const card = renderBlockCard(block, norm, i, false, linkMap, renderCustom, changeContext, keyFor(block, i));
    if (card) out.push(card);
  }
  return <>{out}</>;
}
