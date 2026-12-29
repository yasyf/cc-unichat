import * as React from "react";
import { cn } from "cn";
import { mount as mountArchMap, validate as validateArchDoc, type ArchDoc } from "cc-ui/arch-map";
import { Button } from "./ui";
import { isRecord, nonEmptyText } from "./types";

type Rec = Record<string, unknown>;
export type FlowDirection = "LR" | "RL" | "TD" | "BT";
export type NodeShape = "rect" | "rounded" | "stadium" | "subroutine" | "cylinder" | "circle" | "diamond" | "hexagon";
export type ArchBadgeTone = "ok" | "fail" | "warn" | "info" | "ask";
export type ArchStatus = "live" | "planned" | "retired";
export interface NodeBadge { tone: ArchBadgeTone; text: string }
export interface GraphGroup { id: string; label: string; kind?: string; parentId?: string }
export interface GraphNode {
  id: string;
  label: string;
  sub?: string;
  shape?: NodeShape;
  group?: string;
  status?: ArchStatus;
  badges?: NodeBadge[];
}
export interface GraphEdge {
  from: string;
  to: string;
  label: string;
  dashed: boolean;
  thick?: boolean;
  directed?: boolean;
  bidir?: boolean;
}
export interface ParsedFlow {
  direction: FlowDirection;
  nodes: GraphNode[];
  edges: GraphEdge[];
  groups: Array<{ title: string; nodes: GraphNode[]; edges: GraphEdge[] }> | null;
  inlineGroups?: GraphGroup[];
}

const STAGE_CLS = "pb-diagram-stage w-full max-w-full min-w-0 overflow-x-auto overscroll-x-contain rounded-lg border border-border bg-card focus-visible:outline-2 focus-visible:outline-ring focus-visible:outline-offset-2 [&_.pb-graph-edge.is-active_path]:stroke-primary [&_.pb-graph-edge.is-active_path]:stroke-[2.4] [&_.pb-graph-node.is-active_rect]:stroke-primary [&_.pb-graph-node.is-active_rect]:stroke-[2.2] [&_.pb-graph-node.is-active_polygon]:stroke-primary [&_.pb-graph-node.is-active_polygon]:stroke-[2.2]";
const BADGE_TONES = new Set<ArchBadgeTone>(["ok", "fail", "warn", "info", "ask"]);
const ARCH_STATUSES = new Set<ArchStatus>(["live", "planned", "retired"]);
const NON_FLOW_RE = /^(?:sequenceDiagram|stateDiagram(?:-v2)?|classDiagram|erDiagram|gantt|pie|journey|gitGraph|mindmap|timeline|quadrantChart|requirementDiagram|C4\w+|sankey-beta|xychart-beta|block-beta|packet-beta)\b/i;
const DIRECTIVE_RE = /^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b/i;
const BADGE_STYLE: Record<ArchBadgeTone, { fill: string; stroke: string; text: string }> = {
  ok: { fill: "rgba(16, 185, 129, 0.14)", stroke: "#10b981", text: "#047857" },
  fail: { fill: "rgba(239, 68, 68, 0.14)", stroke: "#ef4444", text: "#b91c1c" },
  warn: { fill: "var(--warn-bg)", stroke: "var(--warn-border)", text: "var(--warn-fg)" },
  info: { fill: "rgba(14, 165, 233, 0.14)", stroke: "#0ea5e9", text: "#0369a1" },
  ask: { fill: "var(--warn-bg)", stroke: "var(--warn-border)", text: "var(--warn-fg)" },
};

const trunc = (s: string, max: number) => (s.length > max ? `${s.slice(0, max - 1)}…` : s);
const asRecs = (v: unknown): Rec[] => (Array.isArray(v) ? v.filter(isRecord) : []);

function cleanMermaidLabel(raw: string): string {
  let t = raw.trim();
  if (t.length >= 2 && ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'")))) {
    t = t.slice(1, -1).replace(/\\(["'])/g, "$1");
  }
  if (t.length >= 2 && t.startsWith("`") && t.endsWith("`")) t = t.slice(1, -1);
  return t
    .replace(/<br\s*\/?>/gi, "\n")
    .replace(/\\n/g, "\n")
    .replace(/#quot;/gi, '"')
    .replace(/#amp;/gi, "&")
    .replace(/#lt;/gi, "<")
    .replace(/#gt;/gi, ">")
    .replace(/#39;/gi, "'")
    .trim();
}

function stripMermaidComment(line: string): string {
  let inQ = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === '"' && line[i - 1] !== "\\") inQ = !inQ;
    else if (!inQ && ch === "%" && line[i + 1] === "%") return line.slice(0, i);
  }
  return line;
}

function splitStatements(line: string): string[] {
  const out: string[] = [];
  let inQ = false, depth = 0, start = 0;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === '"' && line[i - 1] !== "\\") inQ = !inQ;
    else if (!inQ) {
      if (ch === "[" || ch === "(" || ch === "{") depth += 1;
      else if ((ch === "]" || ch === ")" || ch === "}") && depth > 0) depth -= 1;
      else if (ch === ";" && depth === 0) {
        const part = line.slice(start, i).trim();
        if (part) out.push(part);
        start = i + 1;
      }
    }
  }
  const tail = line.slice(start).trim();
  if (tail) out.push(tail);
  return out;
}

const SHAPE_OPENERS: ReadonlyArray<{ open: string; closes: readonly string[]; shape: NodeShape; nest?: [string, string] }> = [
  { open: "(((", closes: [")))"], shape: "circle" },
  { open: "((", closes: ["))"], shape: "circle" },
  { open: "([", closes: ["])"], shape: "stadium" },
  { open: "[[", closes: ["]]"], shape: "subroutine" },
  { open: "[(", closes: [")]"], shape: "cylinder" },
  { open: "{{", closes: ["}}"], shape: "hexagon" },
  { open: "[/", closes: ["/]", "\\]"], shape: "rect" },
  { open: "[\\", closes: ["\\]", "/]"], shape: "rect" },
  { open: "[", closes: ["]"], shape: "rect", nest: ["[", "]"] },
  { open: "(", closes: [")"], shape: "rounded", nest: ["(", ")"] },
  { open: "{", closes: ["}"], shape: "diamond", nest: ["{", "}"] },
  { open: ">", closes: ["]"], shape: "rect" },
];

function readNodeToken(s: string, start: number): { id: string; label: string; shape?: NodeShape; next: number } | null {
  let i = start;
  while (i < s.length && /\s/.test(s[i])) i += 1;
  if (i >= s.length || !/[A-Za-z0-9_]/.test(s[i])) return null;
  const idStart = i;
  while (i < s.length) {
    const ch = s[i];
    if (/[A-Za-z0-9_]/.test(ch)) { i += 1; continue; }
    if (ch === "-" && i + 1 < s.length && /[A-Za-z0-9_]/.test(s[i + 1]) && s[i - 1] !== "-") { i += 1; continue; }
    if (ch === "." && i + 1 < s.length && /[A-Za-z0-9_]/.test(s[i + 1])) { i += 1; continue; }
    break;
  }
  const id = s.slice(idStart, i);
  if (!id) return null;

  let label = "";
  let shape: NodeShape | undefined;
  for (const spec of SHAPE_OPENERS) {
    if (!s.startsWith(spec.open, i)) continue;
    let j = i + spec.open.length, inQ = false, depth = 0, endIdx = -1, closeLen = 0;
    while (j < s.length) {
      const ch = s[j];
      if (ch === '"' && s[j - 1] !== "\\") { inQ = !inQ; j += 1; continue; }
      if (!inQ) {
        if (depth === 0) {
          const hit = spec.closes.find((c) => s.startsWith(c, j));
          if (hit) { endIdx = j; closeLen = hit.length; break; }
        }
        if (spec.nest && ch === spec.nest[0]) depth += 1;
        else if (spec.nest && ch === spec.nest[1] && depth > 0) depth -= 1;
      }
      j += 1;
    }
    if (endIdx !== -1) {
      label = cleanMermaidLabel(s.slice(i + spec.open.length, endIdx));
      shape = spec.shape;
      i = endIdx + closeLen;
    }
    break;
  }
  const clsMatch = s.slice(i).match(/^:::[A-Za-z0-9_-]+/);
  if (clsMatch) i += clsMatch[0].length;
  return { id, label, shape, next: i };
}

function readNodeList(s: string, start: number) {
  const first = readNodeToken(s, start);
  if (!first) return null;
  const list = [first];
  let pos = first.next;
  while (pos < s.length) {
    const rest = s.slice(pos).match(/^\s*&\s*/);
    if (!rest) break;
    const nxt = readNodeToken(s, pos + rest[0].length);
    if (!nxt) break;
    list.push(nxt);
    pos = nxt.next;
  }
  return { list, next: pos };
}

function readArrowToken(s: string, start: number): { label: string; dashed: boolean; thick: boolean; directed: boolean; bidir: boolean; next: number } | null {
  let i = start;
  while (i < s.length && /\s/.test(s[i])) i += 1;
  const tail = s.slice(i);
  if (!tail) return null;

  // Inline dotted label: -. label .-> or -. label .- (allows dots like 1.5s inside label)
  const dotInline = tail.match(/^-\.\s+([\s\S]+?)\s+\.(->|-)/) ?? tail.match(/^-\.([^.\n]+?)\.(->|-)/);
  if (dotInline) {
    return { label: cleanMermaidLabel(dotInline[1]), dashed: true, thick: false, directed: dotInline[2] === "->", bidir: false, next: i + dotInline[0].length };
  }
  // Inline thick label: == label ==> or == label ===
  const thickInline = tail.match(/^==\s+([\s\S]+?)\s+==+(>|=)/);
  if (thickInline) {
    return { label: cleanMermaidLabel(thickInline[1]), dashed: false, thick: true, directed: thickInline[2] === ">", bidir: false, next: i + thickInline[0].length };
  }
  // Inline solid label: -- label --> or -- label ---
  const solidInline = tail.match(/^--\s+([\s\S]+?)\s+--+(>|-)/);
  if (solidInline) {
    return { label: cleanMermaidLabel(solidInline[1]), dashed: false, thick: false, directed: solidInline[2] === ">", bidir: false, next: i + solidInline[0].length };
  }

  const opMatch = tail.match(/^(<--+>|<-+\.+->|<==+>|o--+o|x--+x|-\.+->|--+>|==+>|-\.-|--+[ox]|---+|===+)/);
  if (!opMatch) return null;
  const op = opMatch[1];
  let next = i + op.length;
  let label = "";
  let p = next;
  while (p < s.length && /\s/.test(s[p])) p += 1;
  if (s[p] === "|") {
    let j = p + 1, inQ = false;
    while (j < s.length) {
      if (s[j] === '"' && s[j - 1] !== "\\") inQ = !inQ;
      else if (!inQ && s[j] === "|") break;
      j += 1;
    }
    if (j < s.length && s[j] === "|") {
      label = cleanMermaidLabel(s.slice(p + 1, j));
      next = j + 1;
    }
  }
  const dashed = op.includes(".");
  const thick = op.includes("=");
  const bidir = op.startsWith("<") || op.startsWith("o") || op.startsWith("x");
  const directed = op.endsWith(">") || bidir;
  return { label, dashed, thick, directed, bidir, next };
}

export function parseSimpleFlow(format: "mermaid" | "dot", source: string): ParsedFlow | null {
  const nodes = new Map<string, GraphNode>();
  const edges: GraphEdge[] = [];
  let direction: FlowDirection = "LR";

  const addNode = (t: Map<string, GraphNode>, id: string, lbl: string, shape?: NodeShape, group?: string) => {
    const cid = id.trim(), cl = lbl.trim();
    if (!cid) return;
    const prev = t.get(cid);
    if (!prev) t.set(cid, { id: cid, label: cl || cid, shape, group });
    else {
      if (cl && prev.label === cid) prev.label = cl;
      if (shape && !prev.shape) prev.shape = shape;
      if (group && !prev.group) prev.group = group;
    }
  };

  const lines = String(source ?? "").replace(/\r/g, "").split("\n");
  if (format === "dot") {
    for (const raw of lines) {
      const line = raw.trim().replace(/;$/, "");
      if (!line || line.startsWith("//") || /^(?:di)?graph\b|\{|\}/i.test(line)) continue;
      const em = line.match(/^([A-Za-z0-9_.-]+)\s*->\s*([A-Za-z0-9_.-]+)(?:\s*\[([^\]]*)\])?/);
      if (em) {
        const at = em[3] || "";
        addNode(nodes, em[1], "");
        addNode(nodes, em[2], "");
        edges.push({ from: em[1], to: em[2], label: at.match(/label\s*=\s*"([^"]*)"/)?.[1] || "", dashed: /style\s*=\s*"?dashed"?/i.test(at), directed: true });
        continue;
      }
      const nm = line.match(/^([A-Za-z0-9_.-]+)\s*\[([^\]]*)\]/);
      if (nm) addNode(nodes, nm[1], nm[2].match(/label\s*=\s*"([^"]*)"/)?.[1] || "");
    }
    return nodes.size && edges.length ? { direction, nodes: Array.from(nodes.values()), edges, groups: null } : null;
  }

  type SubRec = { id: string; title: string; parentId?: string; nodes: Map<string, GraphNode>; edges: GraphEdge[]; nodeIds: Set<string>; depth: number };
  const allGroups: SubRec[] = [];
  const stack: SubRec[] = [];
  let hasUngroupedEdge = false, sawHeader = false, hasNestedSubgraph = false;

  for (const rawLine of lines) {
    const cleaned = stripMermaidComment(rawLine).trim();
    if (!cleaned) continue;
    if (!sawHeader) {
      if (NON_FLOW_RE.test(cleaned)) return null;
      const hm = cleaned.match(/^(?:flowchart|graph)(?:\s+(LR|RL|TD|TB|BT))?\s*;?$/i);
      if (hm) {
        sawHeader = true;
        const d = (hm[1] || "LR").toUpperCase();
        direction = d === "TB" ? "TD" : (d as FlowDirection);
        continue;
      }
      sawHeader = true;
    }

    for (const stmt of splitStatements(cleaned)) {
      const sm = stmt.match(/^subgraph\s+(.+)$/i);
      if (sm) {
        const rawSub = sm[1].trim();
        const bracketed = rawSub.match(/^([A-Za-z0-9_.-]+)\s*\[(.+)\]$/);
        const title = bracketed ? cleanMermaidLabel(bracketed[2]) : cleanMermaidLabel(rawSub);
        const id = bracketed ? bracketed[1] : `sub-${allGroups.length + 1}`;
        const parent = stack[stack.length - 1];
        if (parent) hasNestedSubgraph = true;
        const rec: SubRec = { id, title: title || id, parentId: parent?.id, nodes: new Map(), edges: [], nodeIds: new Set(), depth: stack.length };
        allGroups.push(rec);
        stack.push(rec);
        continue;
      }
      if (/^end$/i.test(stmt)) {
        if (stack.length > 0) stack.pop();
        continue;
      }
      if (DIRECTIVE_RE.test(stmt) || stmt.includes("~~~")) continue;

      const curGroup = stack[stack.length - 1] ?? null;
      const topGroup = stack[0] ?? null;
      const reg = (tok: { id: string; label: string; shape?: NodeShape }) => {
        addNode(nodes, tok.id, tok.label, tok.shape, curGroup?.id);
        if (curGroup) curGroup.nodeIds.add(tok.id);
        if (topGroup) addNode(topGroup.nodes, tok.id, tok.label, tok.shape, curGroup?.id);
      };

      const lhsRes = readNodeList(stmt, 0);
      if (!lhsRes) continue;
      let pos = lhsRes.next;
      while (pos < stmt.length && /\s/.test(stmt[pos])) pos += 1;
      if (pos >= stmt.length) {
        lhsRes.list.forEach(reg);
        continue;
      }

      let lhs = lhsRes.list;
      let validChain = true;
      const pendingNodes = [...lhs];
      const pendingEdges: GraphEdge[] = [];
      while (pos < stmt.length) {
        const arr = readArrowToken(stmt, pos);
        if (!arr) { validChain = false; break; }
        const rhsRes = readNodeList(stmt, arr.next);
        if (!rhsRes) { validChain = false; break; }
        for (const a of lhs) {
          for (const b of rhsRes.list) {
            pendingEdges.push({ from: a.id, to: b.id, label: arr.label, dashed: arr.dashed, thick: arr.thick, directed: arr.directed, bidir: arr.bidir });
          }
        }
        pendingNodes.push(...rhsRes.list);
        lhs = rhsRes.list;
        pos = rhsRes.next;
        while (pos < stmt.length && /\s/.test(stmt[pos])) pos += 1;
      }
      if (!validChain || !pendingEdges.length) continue;
      pendingNodes.forEach(reg);
      for (const e of pendingEdges) {
        edges.push(e);
        if (topGroup) topGroup.edges.push(e);
        else hasUngroupedEdge = true;
      }
    }
  }

  if (!nodes.size || !edges.length) return null;
  const topGroups = allGroups.filter((g) => g.depth === 0);
  const crossGroup = edges.some((e) => {
    const ga = nodes.get(e.from)?.group, gb = nodes.get(e.to)?.group;
    return ga && gb && ga !== gb;
  });
  const splitGroups =
    !hasUngroupedEdge && !hasNestedSubgraph && !crossGroup && topGroups.length >= 2 && topGroups.every((g) => g.title && g.nodes.size > 0 && g.edges.length > 0)
      ? topGroups.map((g) => ({ title: g.title, nodes: Array.from(g.nodes.values()), edges: g.edges }))
      : null;
  const inlineGroups: GraphGroup[] | undefined =
    !splitGroups && allGroups.some((g) => g.nodeIds.size > 0)
      ? allGroups.map((g) => ({ id: g.id, label: g.title, parentId: g.parentId }))
      : undefined;
  return { direction, nodes: Array.from(nodes.values()), edges, groups: splitGroups, inlineGroups };
}

export function DirectedGraphSvg({
  nodes, edges, ariaLabel, direction = "LR", groups, activeNodes, activeEdges,
}: {
  nodes: GraphNode[];
  edges: GraphEdge[];
  ariaLabel: string;
  direction?: FlowDirection;
  groups?: readonly GraphGroup[];
  activeNodes?: ReadonlySet<string>;
  activeEdges?: ReadonlySet<string>;
}) {
  const uid = React.useId().replace(/:/g, "");
  const stageRef = React.useRef<HTMLDivElement | null>(null);
  const [hasMoreScroll, setHasMoreScroll] = React.useState(false);
  const markerEndId = `pb-arrow-${uid}`;
  const markerStartId = `pb-arrow-s-${uid}`;
  const vertical = direction === "TD" || direction === "BT";
  const reverse = direction === "RL" || direction === "BT";

  const idSet = new Set(nodes.map((n) => n.id));
  const inDeg = new Map(nodes.map((n) => [n.id, 0]));
  const adj = new Map<string, string[]>(nodes.map((n) => [n.id, []]));
  for (const e of edges) {
    if (idSet.has(e.from) && idSet.has(e.to)) {
      adj.get(e.from)!.push(e.to);
      inDeg.set(e.to, (inDeg.get(e.to) || 0) + 1);
    }
  }
  const layer = new Map<string, number>();
  const queue = nodes.filter((n) => !inDeg.get(n.id)).map((n) => n.id);
  if (!queue.length && nodes.length) queue.push(nodes[0].id);
  queue.forEach((id) => layer.set(id, 0));
  while (queue.length) {
    const cur = queue.shift()!, nxtL = (layer.get(cur) || 0) + 1;
    for (const nxt of adj.get(cur) || []) {
      if (!layer.has(nxt) || (layer.get(nxt)! < nxtL && nxtL < nodes.length)) {
        layer.set(nxt, nxtL);
        queue.push(nxt);
      }
    }
  }

  const groupIndex = new Map((groups ?? []).map((g, idx) => [g.id, idx]));
  const buckets = new Map<number, GraphNode[]>();
  for (const n of nodes) {
    const c = layer.get(n.id) ?? 0;
    buckets.set(c, [...(buckets.get(c) ?? []), n]);
  }
  const layerKeys = Array.from(buckets.keys()).sort((a, b) => (reverse ? b - a : a - b));
  for (const k of layerKeys) {
    buckets.get(k)!.sort((a, b) => (groupIndex.get(a.group ?? "") ?? 999) - (groupIndex.get(b.group ?? "") ?? 999));
  }

  const nodeMeta = new Map<string, { w: number; h: number; lines: string[]; statusPill: string; badges: NodeBadge[] }>();
  for (const n of nodes) {
    const rawLines = String(n.label || n.id).split("\n").map((l) => l.trim()).filter(Boolean).slice(0, 3);
    const lines = rawLines.length ? rawLines.map((l) => trunc(l, 24)) : [trunc(n.id, 24)];
    const statusPill = n.status === "planned" ? "PLANNED" : n.status === "retired" ? "RETIRED" : "";
    const badges = (n.badges ?? []).slice(0, 3);
    const maxChars = Math.max(...lines.map((l) => l.length), n.sub ? Math.min(26, n.sub.length) * 0.85 : 0);
    const badgeW = badges.reduce((sum, b) => sum + ((b.tone === "ask" ? b.text.length + 2 : b.text.length) * 6.2 + 16), 0) + Math.max(0, badges.length - 1) * 4;
    const w = Math.max(148, Math.min(240, Math.ceil(Math.max(maxChars * 7.6 + (statusPill ? 70 : 28), badgeW + 20))));
    const h = 30 + lines.length * 16 + (n.sub ? 15 : 0) + (badges.length ? 22 : 0) + (n.shape === "diamond" ? 14 : 0);
    nodeMeta.set(n.id, { w, h: Math.max(54, h), lines, statusPill, badges });
  }

  const gapMain = vertical ? 56 : 84;
  const gapCross = 26;
  const groupGap = 24;
  const hasGroups = Boolean(groups && groups.length > 0 && nodes.some((n) => n.group && groupIndex.has(n.group)));
  const padX = hasGroups ? 36 : 18;
  const padTop = hasGroups ? 48 : 18;
  const padBottom = hasGroups ? 32 : 18;

  const pos = new Map<string, { x: number; y: number; w: number; h: number }>();
  if (!vertical) {
    const colW = layerKeys.map((k) => Math.max(...buckets.get(k)!.map((n) => nodeMeta.get(n.id)!.w)));
    const colH = layerKeys.map((k) => {
      const list = buckets.get(k)!;
      return list.reduce((acc, n, i) => acc + nodeMeta.get(n.id)!.h + (i > 0 ? (list[i - 1].group !== n.group && (list[i - 1].group || n.group) ? gapCross + groupGap : gapCross) : 0), 0);
    });
    const maxColH = Math.max(54, ...colH);
    let x = padX;
    layerKeys.forEach((k, ci) => {
      const list = buckets.get(k)!;
      let y = padTop + (maxColH - colH[ci]) / 2;
      list.forEach((n, ri) => {
        if (ri > 0) y += list[ri - 1].group !== n.group && (list[ri - 1].group || n.group) ? gapCross + groupGap : gapCross;
        const m = nodeMeta.get(n.id)!;
        pos.set(n.id, { x: x + (colW[ci] - m.w) / 2, y, w: m.w, h: m.h });
        y += m.h;
      });
      x += colW[ci] + gapMain;
    });
  } else {
    const rowH = layerKeys.map((k) => Math.max(...buckets.get(k)!.map((n) => nodeMeta.get(n.id)!.h)));
    const rowW = layerKeys.map((k) => {
      const list = buckets.get(k)!;
      return list.reduce((acc, n, i) => acc + nodeMeta.get(n.id)!.w + (i > 0 ? (list[i - 1].group !== n.group && (list[i - 1].group || n.group) ? gapCross + groupGap : gapCross) : 0), 0);
    });
    const maxRowW = Math.max(148, ...rowW);
    let y = padTop;
    layerKeys.forEach((k, ri) => {
      const list = buckets.get(k)!;
      let x = padX + (maxRowW - rowW[ri]) / 2;
      list.forEach((n, ci) => {
        if (ci > 0) x += list[ci - 1].group !== n.group && (list[ci - 1].group || n.group) ? gapCross + groupGap : gapCross;
        const m = nodeMeta.get(n.id)!;
        pos.set(n.id, { x, y: y + (rowH[ri] - m.h) / 2, w: m.w, h: m.h });
        x += m.w;
      });
      y += rowH[ri] + gapMain;
    });
  }

  // Compute group bounding boxes (child groups before parent groups)
  const groupBoxes = new Map<string, { g: GraphGroup; x: number; y: number; w: number; h: number; depth: number }>();
  if (hasGroups && groups) {
    const depthOf = (id: string, seen = new Set<string>()): number => {
      if (seen.has(id)) return 0;
      seen.add(id);
      const g = groups.find((x) => x.id === id);
      return g?.parentId ? 1 + depthOf(g.parentId, seen) : 0;
    };
    const byDepthDesc = [...groups].sort((a, b) => depthOf(b.id) - depthOf(a.id));
    for (const g of byDepthDesc) {
      let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
      for (const n of nodes) {
        if (n.group !== g.id) continue;
        const p = pos.get(n.id);
        if (!p) continue;
        minX = Math.min(minX, p.x); minY = Math.min(minY, p.y); maxX = Math.max(maxX, p.x + p.w); maxY = Math.max(maxY, p.y + p.h);
      }
      for (const child of groupBoxes.values()) {
        if (child.g.parentId !== g.id) continue;
        minX = Math.min(minX, child.x); minY = Math.min(minY, child.y); maxX = Math.max(maxX, child.x + child.w); maxY = Math.max(maxY, child.y + child.h);
      }
      if (minX < Infinity) {
        const labelW = g.label.length * 7.2 + 24;
        const x = minX - 14, y = minY - 26;
        const w = Math.max(maxX - minX + 28, labelW);
        const h = maxY - minY + 40;
        groupBoxes.set(g.id, { g, x, y, w, h, depth: depthOf(g.id) });
      }
    }
  }

  let minBoundX = 0, minBoundY = 0, maxBoundX = 0, maxBoundY = 0;
  for (const p of pos.values()) {
    minBoundX = Math.min(minBoundX, p.x - 18);
    minBoundY = Math.min(minBoundY, p.y - 18);
    maxBoundX = Math.max(maxBoundX, p.x + p.w + 18);
    maxBoundY = Math.max(maxBoundY, p.y + p.h + 18);
  }
  for (const gb of groupBoxes.values()) {
    minBoundX = Math.min(minBoundX, gb.x - 12);
    minBoundY = Math.min(minBoundY, gb.y - 12);
    maxBoundX = Math.max(maxBoundX, gb.x + gb.w + 12);
    maxBoundY = Math.max(maxBoundY, gb.y + gb.h + 12);
  }
  const shiftX = minBoundX < 0 ? -minBoundX : 0;
  const shiftY = minBoundY < 0 ? -minBoundY : 0;
  const width = Math.max(200, Math.ceil(maxBoundX + shiftX));
  const height = Math.max(90, Math.ceil(maxBoundY + shiftY));
  const orderedGroups = Array.from(groupBoxes.values()).sort((a, b) => a.depth - b.depth);

  React.useEffect(() => {
    const el = stageRef.current;
    if (!el) return;
    const update = () => {
      const more = el.scrollWidth - el.clientWidth > 2 && el.scrollLeft + el.clientWidth < el.scrollWidth - 2;
      setHasMoreScroll(more);
    };
    update();
    const raf = typeof requestAnimationFrame === "function" ? requestAnimationFrame(update) : 0;
    const ro = typeof ResizeObserver !== "undefined" ? new ResizeObserver(update) : null;
    ro?.observe(el);
    el.addEventListener("scroll", update, { passive: true });
    return () => {
      if (raf && typeof cancelAnimationFrame === "function") cancelAnimationFrame(raf);
      ro?.disconnect();
      el.removeEventListener("scroll", update);
    };
  }, [width, height]);

  return (
    <div className="pb-diagram-wrap flex min-w-0 max-w-full flex-col gap-1">
      <div className="relative min-w-0 max-w-full">
        <div ref={stageRef} className={STAGE_CLS} tabIndex={0}>
          <svg className="pb-svg-diagram mx-auto block max-w-none" width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={ariaLabel}>
        <defs>
          <marker id={markerEndId} viewBox="0 0 10 10" refX={8} refY={5} markerWidth={6} markerHeight={6} orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--muted-foreground)" />
          </marker>
          <marker id={markerStartId} viewBox="0 0 10 10" refX={2} refY={5} markerWidth={6} markerHeight={6} orient="auto">
            <path d="M 10 1 L 0 5 L 10 9 z" fill="var(--muted-foreground)" />
          </marker>
        </defs>
        <g transform={shiftX || shiftY ? `translate(${shiftX},${shiftY})` : undefined}>
          {orderedGroups.map(({ g, x, y, w, h }) => (
            <g key={g.id} className="pb-graph-group" data-group-id={g.id} data-group-kind={g.kind || undefined}>
              <rect x={x} y={y} width={w} height={h} rx={12} fill="var(--secondary)" fillOpacity={0.55} stroke="var(--border)" strokeWidth={1.3} strokeDasharray={g.kind === "zone" ? "6 4" : undefined} />
              <text x={x + 12} y={y + 17} fontSize={11.5} fontWeight={600} fill="var(--muted-foreground)">{g.label}</text>
            </g>
          ))}
          {edges.map((e, idx) => {
            const a = pos.get(e.from), b = pos.get(e.to);
            if (!a || !b) return null;
            let d: string, lx: number, ly: number;
            if (e.from === e.to) {
              d = `M ${a.x + a.w / 2} ${a.y} C ${a.x + a.w / 2 - 22} ${a.y - 26}, ${a.x + a.w / 2 + 22} ${a.y - 26}, ${a.x + a.w / 2 + 6} ${a.y}`;
              lx = a.x + a.w / 2; ly = a.y - 18;
            } else if (!vertical) {
              const fwd = b.x >= a.x;
              const x1 = fwd ? a.x + a.w : a.x, y1 = a.y + a.h / 2;
              const x2 = fwd ? b.x : b.x + b.w, y2 = b.y + b.h / 2;
              const mx = (x1 + x2) / 2;
              d = `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`;
              lx = mx; ly = (y1 + y2) / 2 - 6;
            } else {
              const down = b.y >= a.y;
              const x1 = a.x + a.w / 2, y1 = down ? a.y + a.h : a.y;
              const x2 = b.x + b.w / 2, y2 = down ? b.y : b.y + b.h;
              const my = (y1 + y2) / 2;
              d = `M ${x1} ${y1} C ${x1} ${my}, ${x2} ${my}, ${x2} ${y2}`;
              lx = (x1 + x2) / 2; ly = my - 4;
            }
            const lbl = trunc(e.label.replace(/\n+/g, " "), 28);
            const pillW = Math.max(32, lbl.length * 6.4 + 12);
            const directed = e.directed !== false;
            return (
              <g key={idx} className={cn("pb-graph-edge", activeEdges?.has(`${e.from}->${e.to}`) && "is-active")} data-from={e.from} data-to={e.to}>
                <path
                  d={d}
                  fill="none"
                  stroke="var(--muted-foreground)"
                  strokeWidth={e.thick ? 2.6 : 1.6}
                  strokeDasharray={e.dashed ? "5 4" : undefined}
                  markerEnd={directed ? `url(#${markerEndId})` : undefined}
                  markerStart={e.bidir ? `url(#${markerStartId})` : undefined}
                />
                {lbl && (
                  <>
                    <rect x={lx - pillW / 2} y={ly - 10} width={pillW} height={15} rx={4} fill="var(--card)" />
                    <text x={lx} y={ly + 1} textAnchor="middle" fontSize={10.5} fill="var(--muted-foreground)">{lbl}</text>
                  </>
                )}
              </g>
            );
          })}
          {nodes.map((n) => {
            const p = pos.get(n.id), m = nodeMeta.get(n.id);
            if (!p || !m) return null;
            const cx = p.x + p.w / 2;
            const strokeDash = n.status === "planned" ? "5 3" : undefined;
            const opacity = n.status === "retired" ? 0.68 : undefined;
            const titleBlockH = m.lines.length * 16 + (n.sub ? 15 : 0) + (m.badges.length ? 20 : 0);
            const titleStartY = p.y + Math.max(20, (p.h - titleBlockH) / 2 + 12);
            const subY = titleStartY + (m.lines.length - 1) * 16 + 16;
            const badgeY = p.y + p.h - 20;
            const totalBadgeW = m.badges.reduce((sum, b) => sum + ((b.tone === "ask" ? b.text.length + 2 : b.text.length) * 6.2 + 14), 0) + Math.max(0, m.badges.length - 1) * 4;
            let bx = cx - totalBadgeW / 2;

            return (
              <g key={n.id} className={cn("pb-graph-node", activeNodes?.has(n.id) && "is-active")} data-node-id={n.id} data-status={n.status || undefined} data-group={n.group || undefined} opacity={opacity}>
                {n.shape === "diamond" ? (
                  <polygon points={`${cx},${p.y} ${p.x + p.w},${p.y + p.h / 2} ${cx},${p.y + p.h} ${p.x},${p.y + p.h / 2}`} fill="var(--card)" stroke="var(--border)" strokeWidth={1.5} strokeDasharray={strokeDash} />
                ) : n.shape === "hexagon" ? (
                  <polygon points={`${p.x + 12},${p.y} ${p.x + p.w - 12},${p.y} ${p.x + p.w},${p.y + p.h / 2} ${p.x + p.w - 12},${p.y + p.h} ${p.x + 12},${p.y + p.h} ${p.x},${p.y + p.h / 2}`} fill="var(--card)" stroke="var(--border)" strokeWidth={1.5} strokeDasharray={strokeDash} />
                ) : (
                  <>
                    <rect x={p.x} y={p.y} width={p.w} height={p.h} rx={n.shape === "stadium" || n.shape === "circle" ? p.h / 2 : n.shape === "rounded" ? 14 : 10} fill="var(--card)" stroke="var(--border)" strokeWidth={1.5} strokeDasharray={strokeDash} />
                    {n.shape === "cylinder" && <ellipse cx={cx} cy={p.y + 7} rx={p.w / 2 - 2} ry={5} fill="var(--secondary)" stroke="var(--border)" strokeWidth={1.2} />}
                    {n.shape === "subroutine" && (
                      <>
                        <line x1={p.x + 8} y1={p.y} x2={p.x + 8} y2={p.y + p.h} stroke="var(--border)" strokeWidth={1.2} />
                        <line x1={p.x + p.w - 8} y1={p.y} x2={p.x + p.w - 8} y2={p.y + p.h} stroke="var(--border)" strokeWidth={1.2} />
                      </>
                    )}
                  </>
                )}
                {m.statusPill && (
                  <g className="pb-node-status" data-status={n.status}>
                    <rect x={p.x + p.w - 58} y={p.y - 9} width={54} height={16} rx={8} fill="var(--warn-bg)" stroke="var(--warn-border)" strokeWidth={1} />
                    <text x={p.x + p.w - 31} y={p.y + 2} textAnchor="middle" fontSize={9.5} fontWeight={700} fill="var(--warn-fg)">{m.statusPill}</text>
                  </g>
                )}
                <text x={cx} y={titleStartY} textAnchor="middle" fontSize={12.5} fontWeight={600} fill="var(--foreground)">
                  {m.lines.map((line, li) => (
                    <tspan key={li} x={cx} dy={li === 0 ? 0 : 16}>{line}</tspan>
                  ))}
                </text>
                {n.sub && <text x={cx} y={subY} textAnchor="middle" fontSize={10} fill="var(--muted-foreground)">{trunc(n.sub, 26)}</text>}
                {m.badges.map((badge, bi) => {
                  const text = badge.tone === "ask" ? `? ${badge.text}` : badge.text;
                  const bw = text.length * 6.2 + 14;
                  const st = BADGE_STYLE[badge.tone];
                  const curX = bx;
                  bx += bw + 4;
                  return (
                    <g key={bi} className="pb-node-badge" data-tone={badge.tone}>
                      <rect x={curX} y={badgeY} width={bw} height={16} rx={8} fill={st.fill} stroke={st.stroke} strokeWidth={1} />
                      <text x={curX + bw / 2} y={badgeY + 11.5} textAnchor="middle" fontSize={9.5} fontWeight={600} fill={st.text}>{text}</text>
                    </g>
                  );
                })}
              </g>
            );
          })}
        </g>
      </svg>
        </div>
        {hasMoreScroll && (
          <div className="pb-diagram-scroll-fade pointer-events-none absolute inset-y-px right-px w-8 rounded-r-lg bg-gradient-to-l from-card to-transparent" aria-hidden="true" />
        )}
      </div>
      {hasMoreScroll && (
        <div className="flex justify-end">
          <span className="pb-diagram-scroll-cue inline-flex items-center rounded-full border border-border bg-secondary px-2 py-0.5 text-[0.6875rem] font-medium text-muted-foreground" aria-hidden="true">
            Scroll →
          </span>
        </div>
      )}
    </div>
  );
}

function ArchMapView({ doc, onError }: { doc: ArchDoc; onError: () => void }) {
  const hostRef = React.useRef<HTMLDivElement | null>(null);
  const onErrorRef = React.useRef(onError);
  onErrorRef.current = onError;

  React.useEffect(() => {
    const el = hostRef.current;
    if (!el || !el.isConnected) return;
    try {
      const handle = mountArchMap(el, doc, { key: false, compact: false });
      if (handle.problems.length) {
        handle.destroy();
        onErrorRef.current();
        return;
      }
      return () => handle.destroy();
    } catch {
      onErrorRef.current();
    }
  }, [doc]);

  return <div ref={hostRef} className="pb-arch-map w-full min-w-0 max-w-full overflow-hidden" data-arch-engine="cc-ui" />;
}

function normalizeBadges(raw: unknown): NodeBadge[] {
  return asRecs(raw).flatMap((b) => {
    const text = nonEmptyText(b.text);
    const tone = typeof b.tone === "string" && BADGE_TONES.has(b.tone as ArchBadgeTone) ? (b.tone as ArchBadgeTone) : "info";
    return text ? [{ tone, text }] : [];
  });
}

function ArchFallbackView({
  doc, fallbackTitle, renderInline,
}: {
  doc: Rec;
  fallbackTitle: string;
  renderInline: (text: string) => React.ReactNode;
}) {
  const [storyIdx, setStoryIdx] = React.useState(0);
  const heading = nonEmptyText(doc.title) || nonEmptyText(doc.name);
  const groups: GraphGroup[] = asRecs(doc.groups)
    .filter((g) => typeof g.id === "string" && Boolean(nonEmptyText(g.label)))
    .map((g) => ({
      id: g.id as string,
      label: nonEmptyText(g.label),
      kind: nonEmptyText(g.kind) || undefined,
      parentId: nonEmptyText(g.in) || undefined,
    }));
  const nodes: GraphNode[] = asRecs(doc.nodes)
    .filter((n) => typeof n.id === "string")
    .map((n) => ({
      id: n.id as string,
      label: nonEmptyText(n.name) || (n.id as string),
      sub: nonEmptyText(n.role) || nonEmptyText(n.medium) || nonEmptyText(n.kind) || undefined,
      group: nonEmptyText(n.group) || undefined,
      status: typeof n.status === "string" && ARCH_STATUSES.has(n.status as ArchStatus) ? (n.status as ArchStatus) : undefined,
      badges: normalizeBadges(n.badges),
    }));
  const edges: GraphEdge[] = asRecs(doc.edges)
    .filter((e) => typeof e.from === "string" && typeof e.to === "string")
    .map((e) => ({
      from: e.from as string,
      to: e.to as string,
      label: nonEmptyText(e.label),
      dashed: e.kind === "copy" || e.kind === "async" || e.kind === "control",
      directed: true,
    }));
  const stories = asRecs(doc.stories).filter((s) => typeof s.label === "string" && Array.isArray(s.steps));
  const active = Math.min(storyIdx, Math.max(0, stories.length - 1));
  const activeStory = stories[active];
  const steps = asRecs(activeStory?.steps);
  const activeNodes = new Set<string>(), activeEdges = new Set<string>();
  for (const st of steps) {
    if (typeof st.from === "string") activeNodes.add(st.from);
    if (typeof st.to === "string") activeNodes.add(st.to);
    if (typeof st.from === "string" && typeof st.to === "string") activeEdges.add(`${st.from}->${st.to}`);
  }
  const notes = asRecs(doc.notes).filter((n) => Boolean(nonEmptyText(n.text)));

  return (
    <div className="pb-arch flex min-w-0 flex-col gap-2.5">
      {heading && <p className="pb-arch-title m-0 text-[0.9375rem] font-semibold break-words">{heading}</p>}
      {stories.length > 0 && nodes.length > 0 && (
        <div className="pb-arch-stories flex flex-wrap gap-1.5" role="tablist" aria-label="Architecture walkthroughs">
          {stories.map((s, i) => (
            <Button key={i} type="button" role="tab" size="sm" variant={i === active ? "secondary" : "outline"} aria-selected={i === active} className={cn("pb-tab-btn", i === active && "is-active font-semibold")} onClick={() => setStoryIdx(i)}>
              {s.label as string}
            </Button>
          ))}
        </div>
      )}
      {nodes.length > 0 && (
        <DirectedGraphSvg
          nodes={nodes}
          edges={edges}
          groups={groups}
          ariaLabel={heading || fallbackTitle}
          activeNodes={activeStory ? activeNodes : undefined}
          activeEdges={activeStory ? activeEdges : undefined}
        />
      )}
      {activeStory && nodes.length > 0 && (
        <ol className="pb-arch-steps m-0 flex list-decimal flex-col gap-1 pl-5 text-sm">
          {steps.map((st, i) => (
            <li key={i} className="pb-arch-step data-[tone=bad]:text-destructive" data-tone={st.mark === "risk" ? "bad" : undefined}>
              {renderInline(String(st.say ?? ""))}
            </li>
          ))}
        </ol>
      )}
      {notes.length > 0 && (
        <ul className="pb-list pb-arch-notes m-0 flex list-disc flex-col gap-1 pl-5 text-sm">
          {notes.map((n, i) => <li key={i}>{renderInline(n.text as string)}</li>)}
        </ul>
      )}
    </div>
  );
}

export function ArchView({
  doc, fallbackTitle, renderInline,
}: {
  doc: Rec;
  fallbackTitle: string;
  renderInline: (text: string) => React.ReactNode;
}) {
  const [failed, setFailed] = React.useState(false);
  const validCcUi = React.useMemo(() => validateArchDoc(doc).length === 0, [doc]);
  const useCcUi = validCcUi && !failed && typeof window !== "undefined";

  React.useEffect(() => { setFailed(false); }, [doc]);

  if (useCcUi) return <ArchMapView doc={doc as unknown as ArchDoc} onError={() => setFailed(true)} />;
  return <ArchFallbackView doc={doc} fallbackTitle={fallbackTitle} renderInline={renderInline} />;
}
