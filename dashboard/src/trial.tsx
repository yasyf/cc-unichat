import * as React from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import * as UI from "./ui";

declare const __TRIAL_RUNTIME_MODE__: boolean | undefined, __TRIAL_CSS__: string | undefined, __TRIAL_RUNTIME_JS__: string | undefined;

/** Sandboxed trial document builder and frame exposing real `./ui` controls and pieces on `window.kit.ui`. */
export interface TrialBlock { kind?: "custom"; title?: string; height?: number; html?: string; css?: string; code?: string; }
export type TrialUiApi = Readonly<typeof UI & Pick<typeof React, "Fragment" | "useState" | "useEffect" | "useMemo">> & {
  readonly h: typeof React.createElement;
  readonly mount: (target: string | Element, view: React.ComponentType | React.ReactNode) => () => void;
};

export const CUSTOM_CSP = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:";

const MIN_H = 80, DEFAULT_H = 220, MAX_H = 2400;
const KIT_COMPAT_CSS = `:root{--bg:#ffffff;--panel:#f4f4f5;--ink:#18181b;--ink-2:#3f3f46;--muted:#71717a;--line:#e4e4e7;--accent:#266b5c;--accent-soft:#eaf3ee;--warn:#a66a1d;--bad:#b23f2c;--good:#246b4d;font:14px/1.5 ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;color:var(--ink)}
@media(prefers-color-scheme:dark){:root{--bg:#18181b;--panel:#27272a;--ink:#fafafa;--ink-2:#d4d4d8;--muted:#a1a1aa;--line:rgba(255,255,255,.14);--accent:#4fd1a5;--accent-soft:rgba(79,209,165,.14);--warn:#f59e0b;--bad:#f87171;--good:#34d399}}
@layer base{*{box-sizing:border-box}html,body{margin:0;padding:0;background:transparent;color:var(--ink);overflow-x:hidden;max-width:100%}body{padding:8px;min-width:0}p:last-child{margin-bottom:0}button,input,select,textarea{font:inherit;color:inherit}button{cursor:pointer}}
@layer base{@media(prefers-color-scheme:dark){html,body{background:var(--bg);color-scheme:dark}}html.dark,html.dark body,html[data-theme="dark"],html[data-theme="dark"] body{background:var(--background);color:var(--foreground);color-scheme:dark}}
@layer components{.kit-btn{padding:6px 12px;border:1px solid var(--line);border-radius:8px;background:var(--bg);color:var(--ink);font-weight:600}.kit-btn.primary{border-color:var(--accent);background:var(--accent);color:#fff}.kit-card{display:grid;gap:6px;padding:12px 14px;border:1px solid var(--line);border-radius:10px;background:var(--bg)}.kit-ring{display:inline-grid;justify-items:center;gap:4px;margin:0}.kit-ring svg{width:64px;height:64px;transform:rotate(-90deg)}.kit-ring circle{fill:none;stroke:var(--line);stroke-width:6}.kit-ring circle.done{stroke:var(--accent);stroke-linecap:round;transition:stroke-dasharray .4s ease}.kit-ring figcaption{color:var(--muted);font-size:12px}.kit-ring b{color:var(--ink);font-size:15px}}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important}}`;

const safeScript = (src: string) => src.replace(/<\/script/gi, "<\\/script");
const safeStyle = (src: string) => src.replace(/<\/style/gi, "<\\/style");
const scopeUiTokens = (src: string) => safeStyle(src).replace(/(?<![\w-])--(muted|accent)(?![\w-])/g, "--ui-$1");
const clampH = (v: number, minH: number) =>
  Math.max(Math.max(MIN_H, Math.min(MAX_H, minH)), Math.min(MAX_H, Math.ceil(v)));

export function trialDocument(frameId: string, block: TrialBlock): string {
  const sharedCss = typeof __TRIAL_CSS__ === "string" ? __TRIAL_CSS__ : "";
  const runtimeJs = typeof __TRIAL_RUNTIME_JS__ === "string" ? __TRIAL_RUNTIME_JS__ : "";
  const css = [scopeUiTokens(sharedCss), KIT_COMPAT_CSS, safeStyle(block.css ?? "")].filter(Boolean).join("\n");
  const html = typeof block.html === "string" ? block.html : '<div id="app" data-kit-component="custom"></div>';
  const runtimeTag = runtimeJs
    ? `<script>window.__ccuFrameId=${safeScript(JSON.stringify(frameId))};</script><script>${safeScript(runtimeJs)}</script>`
    : "";
  const codeTag = typeof block.code === "string" && block.code.length > 0 ? `<script>${safeScript(block.code)}</script>` : "";
  return `<!doctype html><html><head><meta http-equiv="Content-Security-Policy" content="${CUSTOM_CSP}"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>${css}</style></head><body>${runtimeTag}${html}${codeTag}</body></html>`;
}

type FrameEntry = { iframe: HTMLIFrameElement; minHeight: number; probeBoost: number; pending?: Record<string, unknown> };
const activeFrames = new Map<string, FrameEntry>();
let listenerBound = false;

function flushFrameState(entry: FrameEntry, msg?: Record<string, unknown>): void {
  const s = msg ?? entry.pending;
  if (!s) return;
  entry.pending = undefined;
  const ds = entry.iframe.dataset;
  if (typeof s.state === "string") ds.kitState = s.state;
  if (typeof s.error === "string" && s.error) ds.kitError = s.error;
  if (typeof s.overflow === "boolean") ds.kitOverflow = String(s.overflow);
}

function applyFrameHeight(entry: FrameEntry, h: number, sb: boolean, measured: boolean): boolean {
  if (!h) { if (measured) { entry.probeBoost = 0; flushFrameState(entry); } return false; }
  if (sb && h < MAX_H) {
    if (entry.probeBoost > 0 && !measured) return true;
    const curH = parseInt(entry.iframe.style.height, 10) || 0, nextBoost = entry.probeBoost ? Math.min(MAX_H, entry.probeBoost * 2) : 64;
    const probed = clampH(Math.max(h, curH) + nextBoost, entry.minHeight);
    if (probed > curH && entry.probeBoost < MAX_H) { entry.probeBoost = nextBoost; entry.iframe.style.height = `${probed}px`; entry.iframe.contentWindow?.postMessage({ type: "cc-ui:measure" }, "*"); return true; }
  }
  entry.probeBoost = 0; entry.iframe.style.height = `${h}px`; flushFrameState(entry);
  return false;
}

function handleFrameMessage(event: MessageEvent): void {
  const msg = event.data as Record<string, unknown> | null;
  if (!msg || typeof msg !== "object" || typeof msg.id !== "string") return;
  const entry = activeFrames.get(msg.id);
  if (!entry || !entry.iframe.isConnected || event.source !== entry.iframe.contentWindow) return;
  const h = typeof msg.height === "number" && Number.isFinite(msg.height) && msg.height > 0 ? clampH(msg.height, entry.minHeight) : 0;
  const sb = msg.sb === true, measured = msg.measured === true;
  if (msg.type === "cc-ui:ready") entry.iframe.contentWindow?.postMessage({ type: "cc-ui:rows", scope: "isolated", rows: {}, now: Date.now() }, "*");
  else if (msg.type === "cc-ui:height") applyFrameHeight(entry, h, sb, measured);
  else if (msg.type === "cc-ui:reveal") {
    applyFrameHeight(entry, h, sb, false);
    const top = msg.top, bottom = msg.bottom, vh = window.innerHeight || document.documentElement.clientHeight || 0;
    if (vh > 0 && typeof top === "number" && typeof bottom === "number" && Number.isFinite(top) && Number.isFinite(bottom) && bottom > top) {
      const rect = entry.iframe.getBoundingClientRect(), pad = 16;
      const resTop = rect.top + Math.max(0, Math.min(rect.height, top)), resBottom = rect.top + Math.max(0, Math.min(rect.height, bottom));
      const delta = resBottom > vh - pad ? Math.min(Math.ceil(resBottom - (vh - pad)), Math.max(0, Math.floor(resTop - pad))) : resTop < pad ? Math.floor(resTop - pad) : 0;
      if (delta !== 0) window.scrollBy({ top: delta, behavior: "auto" });
    }
  } else if (msg.type === "cc-ui:state") {
    if (h) { if (applyFrameHeight(entry, h, sb, false)) entry.pending = msg; else flushFrameState(entry, msg); }
    else if (msg.state === "ready") { entry.pending = msg; entry.iframe.contentWindow?.postMessage({ type: "cc-ui:measure" }, "*"); }
    else flushFrameState(entry, msg);
  } else if (msg.type === "cc-ui:error" && typeof msg.message === "string" && msg.message) {
    entry.iframe.dataset.kitError = entry.iframe.dataset.kitError ? `${entry.iframe.dataset.kitError}; ${msg.message}` : msg.message;
  }
}

export function TrialFrame({ block }: { block: TrialBlock }) {
  const id = `pb-frame-${React.useId().replace(/[^a-zA-Z0-9_-]/g, "")}`;
  const iframeRef = React.useRef<HTMLIFrameElement | null>(null);
  const rawH = Number(block.height);
  const minHeight = Number.isFinite(rawH) && rawH > 0 ? clampH(rawH, MIN_H) : MIN_H;
  const initialHeight = Number.isFinite(rawH) && rawH > 0 ? minHeight : DEFAULT_H;
  const title = typeof block.title === "string" && block.title.trim() ? block.title.trim() : "Custom interactive view";
  const srcdoc = React.useMemo(
    () => trialDocument(id, { html: block.html, css: block.css, code: block.code }),
    [id, block.html, block.css, block.code],
  );

  (typeof window !== "undefined" ? React.useLayoutEffect : React.useEffect)(() => {
    if (!listenerBound && typeof window !== "undefined") { listenerBound = true; window.addEventListener("message", handleFrameMessage); }
    const iframe = iframeRef.current;
    if (!iframe) return;
    iframe.dataset.kitState = "loading";
    delete iframe.dataset.kitError;
    delete iframe.dataset.kitOverflow;
    iframe.style.height = `${initialHeight}px`;
    activeFrames.set(id, { iframe, minHeight, probeBoost: 0 });
    return () => { activeFrames.delete(id); };
  }, [id, minHeight, initialHeight, srcdoc]);

  return (
    <div className="pb-custom-host" data-cc-custom-key={id}>
      <iframe
        ref={iframeRef} className="pb-custom-frame" sandbox="allow-scripts" referrerPolicy="no-referrer"
        title={title} data-cc-frame={id} data-kit-state="loading" style={{ height: `${initialHeight}px` }} srcDoc={srcdoc}
      />
    </div>
  );
}

function patchDom(host: Element, html: string): void {
  const tpl = document.createElement("template");
  tpl.innerHTML = html;
  const rec = (oldNode: ParentNode, nextNode: ParentNode): void => {
    const keys = new Map<string, Element>(Array.from(oldNode.children).flatMap((n) => ((n as HTMLElement).dataset?.key ? [[(n as HTMLElement).dataset.key!, n]] : [])));
    let cur = oldNode.firstChild;
    for (const next of Array.from(nextNode.childNodes)) {
      const k = next.nodeType === 1 ? (next as HTMLElement).dataset?.key ?? null : null;
      const curKey = cur?.nodeType === 1 ? (cur as HTMLElement).dataset?.key : null;
      const kept = k ? keys.get(k) ?? null : cur && cur.nodeType === next.nodeType && cur.nodeName === next.nodeName && !curKey ? cur : null;
      if (!kept) { oldNode.insertBefore(next, cur); continue; }
      if (kept !== cur) oldNode.insertBefore(kept, cur);
      if (kept.nodeType === 3) { if (kept.textContent !== next.textContent) kept.textContent = next.textContent; }
      else {
        const kEl = kept as Element, nEl = next as Element;
        for (const a of Array.from(kEl.attributes)) if (!nEl.hasAttribute(a.name) && !(a.name === "open" && kEl.tagName === "DETAILS")) kEl.removeAttribute(a.name);
        for (const a of Array.from(nEl.attributes)) if (kEl.getAttribute(a.name) !== a.value && !(a.name === "open" && kEl.tagName === "DETAILS")) kEl.setAttribute(a.name, a.value);
        if (kEl.tagName !== "INPUT" && kEl.tagName !== "TEXTAREA") rec(kEl, nEl);
      }
      cur = kept.nextSibling;
    }
    while (cur) { const n = cur.nextSibling; cur.remove(); cur = n; }
  };
  rec(host, tpl.content);
}

function installTrialRuntime(): void {
  const win = window as Window & { __ccuFrameId?: string; pageErrors?: string[]; kit?: unknown };
  const frameId = typeof win.__ccuFrameId === "string" ? win.__ccuFrameId : "";
  delete win.__ccuFrameId;
  const drawers = new Set<(rows: unknown, payload: unknown) => unknown>();
  let lastPayload: Record<string, unknown> | null = null, drawing = Promise.resolve();
  win.pageErrors = [];
  const reportError = (msg: unknown) => { win.pageErrors?.push(String(msg)); window.parent.postMessage({ type: "cc-ui:error", id: frameId, message: String(msg) }, "*"); };
  const origError = console.error.bind(console);
  console.error = (...args: unknown[]) => { reportError(args.map(String).join(" ")); origError(...args); };
  window.addEventListener("error", (e) => reportError(e.message || String(e.error)));
  window.addEventListener("unhandledrejection", (e) => reportError(String(e.reason)));
  const mq = typeof matchMedia === "function" ? matchMedia("(prefers-color-scheme: dark)") : null;
  const syncTheme = () => document.documentElement.classList.toggle("dark", Boolean(mq?.matches));
  syncTheme();
  mq?.addEventListener?.("change", syncTheme);

  const esc = (s: unknown) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c] ?? c);
  const time = (at: unknown) => { const ms = typeof at === "number" ? (at < 1e12 ? at * 1000 : at) : Date.parse(String(at)); return Number.isNaN(ms) ? "" : new Date(ms).toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" }); };
  const ring = (done: number, total: number, label = "") => { const c = 2 * Math.PI * 26, fill = total ? (done / total) * c : 0; return `<figure class="kit-ring" data-kit-component="progress" role="img" aria-label="${esc(`${done} of ${total} ${label}`)}"><svg viewBox="0 0 64 64"><circle r="26" cx="32" cy="32"/><circle class="done" r="26" cx="32" cy="32" stroke-dasharray="${fill} ${c}"/></svg><figcaption><b>${done}</b>/${total} ${esc(label)}</figcaption></figure>`; };
  const counter = (el: HTMLElement, to: unknown) => { el.dataset.kitCount = String(to); el.textContent = String(to); };
  const prose = (text: unknown) => String(text ?? "").split(/\n\s*\n/).filter((p) => p.trim()).map((p) => `<p>${esc(p).replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>").replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\n/g, "<br>")}</p>`).join("");
  const measureHeight = () => {
    const de = document.documentElement, b = document.body, ds = de && de.scrollHeight > de.clientHeight ? de.scrollHeight : 0;
    return Math.ceil(Math.max(b?.scrollHeight ?? 0, b?.getBoundingClientRect?.().height ?? 0, de?.getBoundingClientRect?.().height ?? 0, ds));
  };
  const hasVScroll = () => { const de = document.documentElement; return Boolean(de && typeof de.clientWidth === "number" && de.clientWidth > 0 && (window.innerWidth || 0) - de.clientWidth > 1); };
  const postHeight = (measured = false) => window.parent.postMessage({ type: "cc-ui:height", id: frameId, height: measureHeight(), sb: hasVScroll(), ...(measured ? { measured: true } : {}) }, "*");
  const setState = (state: string, error?: string) => {
    document.documentElement.dataset.kitState = state;
    if (error) document.documentElement.dataset.kitError = error;
    window.parent.postMessage({ type: "cc-ui:state", id: frameId, state, error, overflow: document.documentElement.scrollWidth > window.innerWidth + 1, height: measureHeight(), sb: hasVScroll() }, "*");
  };
  const runDrawers = (payload: Record<string, unknown>) => {
    drawing = drawing.then(async () => { document.documentElement.dataset.kitState = "drawing"; for (const draw of drawers) await draw(payload.rows, payload); setState("ready"); })
      .catch((err: unknown) => { const msg = err instanceof Error ? err.message : String(err); reportError(msg); setState("failed", msg); });
  };
  const live = (draw: (rows: unknown, payload: unknown) => unknown) => { drawers.add(draw); if (lastPayload) runDrawers(lastPayload); return () => { drawers.delete(draw); }; };
  const roots = new WeakMap<Element, Root>();
  const mount: TrialUiApi["mount"] = (target, view) => {
    const el = typeof target === "string" ? document.querySelector(target) : target;
    if (!el) throw new Error(`Trial mount target not found: ${String(target)}`);
    const root = roots.get(el) ?? createRoot(el);
    roots.set(el, root);
    const node = typeof view === "function" ? React.createElement(view as React.ComponentType) : view;
    try { flushSync(() => root.render(node)); } catch { root.render(node); }
    return () => { roots.delete(el); root.unmount(); };
  };
  const ui: TrialUiApi = Object.freeze({ ...UI, compare: Object.freeze({ ...UI.compare }), h: React.createElement, Fragment: React.Fragment, useState: React.useState, useEffect: React.useEffect, useMemo: React.useMemo, mount });
  win.kit = Object.freeze({ live, patch: patchDom, prose, ring, counter, esc, time, ui });
  window.addEventListener("message", (e) => {
    const d = e.source === window.parent && e.data && typeof e.data === "object" ? (e.data as Record<string, unknown>) : null;
    if (!d) return;
    if (d.type === "cc-ui:measure") { if (typeof requestAnimationFrame === "function") requestAnimationFrame(() => requestAnimationFrame(() => postHeight(true))); else postHeight(true); return; }
    if (d.type === "cc-ui:rows") { lastPayload = d; runDrawers(lastPayload); }
  });
  const CTRL_SEL = "button,input,select,textarea,[role='button'],[role='tab'],[role='radio'],[role='checkbox']";
  const isControl = (n: Node | null): boolean => Boolean(n && n.nodeType === 1 && (n as Element).matches(CTRL_SEL));
  let interactTrigger: Element | null = null, revealTimer = 0, revealRaf = 0;
  const changedNodes = new Set<Element>();
  const collectMutation = (m: MutationRecord) => {
    if (!revealTimer) return;
    if (m.type === "characterData") {
      const p = m.target.parentElement;
      if (p && (!interactTrigger || !interactTrigger.contains(p))) changedNodes.add(p);
      return;
    }
    if (m.type === "childList") {
      let added = false;
      for (const n of Array.from(m.addedNodes)) {
        if (n.nodeType === 1 && (!interactTrigger || !interactTrigger.contains(n))) { changedNodes.add(n as Element); added = true; }
        else if (n.nodeType === 3 && n.textContent?.trim() && m.target.nodeType === 1 && (!interactTrigger || !interactTrigger.contains(m.target))) {
          changedNodes.add(m.target as Element); added = true;
        }
      }
      if (!added && m.removedNodes.length && m.target.nodeType === 1 && !isControl(m.target)) changedNodes.add(m.target as Element);
      return;
    }
    if (m.type === "attributes" && m.target.nodeType === 1 && m.target !== document.documentElement && m.target !== document.body && !isControl(m.target)) {
      changedNodes.add(m.target as Element);
    }
  };
  const flushReveal = () => {
    revealRaf = 0;
    if (revealObs) for (const m of revealObs.takeRecords()) collectMutation(m);
    const list = Array.from(changedNodes).filter((n) => n.isConnected);
    const nonCtrl = list.filter((n) => !isControl(n));
    const sy = window.scrollY || 0;
    let top = Infinity, bottom = -Infinity;
    for (const n of nonCtrl.length ? nonCtrl : list) {
      const r = n.getBoundingClientRect();
      if (r.width > 0 && r.height > 0) { if (r.top + sy < top) top = r.top + sy; if (r.bottom + sy > bottom) bottom = r.bottom + sy; }
    }
    if (bottom > top) {
      window.parent.postMessage({ type: "cc-ui:reveal", id: frameId, top: Math.floor(top), bottom: Math.ceil(bottom), height: measureHeight(), sb: hasVScroll() }, "*");
      changedNodes.clear();
    }
  };
  const revealObs = typeof MutationObserver !== "undefined" ? new MutationObserver((list) => {
    for (const m of list) collectMutation(m);
    if (revealTimer && changedNodes.size && !revealRaf) revealRaf = requestAnimationFrame(flushReveal);
  }) : null;
  const onInteract = (e: Event) => {
    const t = e.target instanceof Element ? e.target : null;
    interactTrigger = t ? t.closest(CTRL_SEL) || t : null;
    changedNodes.clear();
    if (revealObs && document.body) revealObs.observe(document.body, { subtree: true, childList: true, characterData: true, attributes: true });
    if (revealTimer) window.clearTimeout(revealTimer);
    revealTimer = window.setTimeout(() => { revealTimer = 0; interactTrigger = null; revealObs?.disconnect(); }, 250);
    if (!revealRaf) revealRaf = requestAnimationFrame(flushReveal);
  };
  if (typeof document.addEventListener === "function") {
    for (const ev of ["click", "change", "input"] as const) document.addEventListener(ev, onInteract, true);
  }
  if (typeof ResizeObserver !== "undefined") { const ro = new ResizeObserver(() => postHeight()); ro.observe(document.documentElement); if (document.body) ro.observe(document.body); }
  (document as Document & { fonts?: { ready?: Promise<unknown> } }).fonts?.ready?.then?.(() => postHeight());
  window.addEventListener("load", () => {
    window.parent.postMessage({ type: "cc-ui:ready", id: frameId }, "*");
    if (!drawers.size) { const de = document.documentElement; if (typeof de.clientWidth === "number" && de.clientWidth === 0 && typeof requestAnimationFrame === "function") requestAnimationFrame(() => setState("ready")); else setState("ready"); }
  });
}

if (typeof __TRIAL_RUNTIME_MODE__ !== "undefined" && __TRIAL_RUNTIME_MODE__) installTrialRuntime();
