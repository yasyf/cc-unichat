import * as React from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { ItemQuestionsSection, QuestionsCard, useScopedQuestions } from "./actions";
import { ensureCcPageDefined, findStandalonePageScript, PageLinkProvider, readStandalonePage, StandalonePageApp } from "./cc-page";
import { ApprovalView, DriveContext, type DriveContextData } from "./context";
import { DecisionPanel, DriveListView, FocusedItemBanner, LinkedPageView, ResolvedLinkView, WaitingList, type DecisionItem, type DecisionNotice, type RetainedAnswer } from "./decision";
import { DriveHeader } from "./drive-header";
import { KeyboardShortcuts } from "./shortcuts";
import { isDrivePaused, isPositiveInt, isRecord, nonEmptyText, type DriveSummaryItem } from "./types";
import { startBoardBoot, useBoard } from "./use-board";

const APP_START_MS = typeof performance !== "undefined" ? performance.now() : 0;
const WORKSPACE_CLS = "container workspace mx-auto grid w-full max-w-[70rem] grid-cols-1 items-start gap-2 px-2.5 pt-1.5 pb-5 sm:gap-3.5 sm:px-4 sm:pt-3 sm:pb-8 min-[860px]:grid-cols-[minmax(0,1fr)_19.5rem] min-[860px]:gap-5";

export interface OfflinePreviewData {
  drive: Omit<DriveContextData, "decisions"> & { decisions: readonly DecisionItem[] };
  drives: readonly DriveSummaryItem[];
}

export function readOfflinePreview(
  doc: Pick<Document, "getElementById"> | null | undefined = typeof document !== "undefined" ? document : null,
): { found: false } | { found: true; data: OfflinePreviewData | null; error: string | null } {
  const el = findStandalonePageScript(doc, "ccu-preview");
  if (!el) return { found: false };
  try {
    const raw = JSON.parse(el.textContent ?? ""), drv = isRecord(raw) && isRecord(raw.drive) ? raw.drive : null;
    if (!drv || typeof drv.id !== "string" || !Array.isArray(drv.decisions)) return { found: true, data: null, error: "Offline preview payload is invalid." };
    const drives = Array.isArray(raw.drives) && raw.drives.length
      ? (raw.drives as DriveSummaryItem[])
      : [{ id: drv.id, name: nonEmptyText(drv.name) || drv.id, active: true, waiting: drv.decisions.length }];
    return { found: true, data: { drive: drv as unknown as OfflinePreviewData["drive"], drives }, error: null };
  } catch {
    return { found: true, data: null, error: "Offline preview payload could not be parsed." };
  }
}

export function PreviewApp({ data, error = null }: { data: OfflinePreviewData | null; error?: string | null }) {
  const decisions = data?.drive.decisions ?? [], [sel, setSel] = React.useState<string | null>(decisions[0]?.id ?? null);
  const [ret, setRet] = React.useState<RetainedAnswer | null>(null), [notice, setNotice] = React.useState<DecisionNotice | null>(null);
  const active = decisions.find((d) => d.id === sel) ?? decisions[0] ?? null;
  if (!data) return <StandalonePageApp page={null} error={error || "Offline preview unavailable."} />;
  return (<>
    <DriveHeader drives={data.drives} drivesLoading={false} selectedDriveId={data.drive.id} driveData={data.drive} onSelectDrive={() => {}} onRefresh={() => {}} />
    <PageLinkProvider onOpenPage={() => {}}>
      <main id="workspace" data-offline-preview="true" className={WORKSPACE_CLS}>
        <div className="flex min-w-0 flex-col gap-1.5 sm:gap-2.5">
          <DecisionPanel decision={ret ? null : active} retainedAnswer={ret} notice={notice} hasDrives
            onAnswer={(id, _optId, opt) => { setRet({ id, title: active?.title, label: opt.label, answer_seq: 1, decision: active }); setNotice({ kind: "saved", text: "Preview only — answer not sent." }); }}
            onUndo={() => { setRet(null); setNotice({ kind: "undone", text: "Preview only — answer cleared." }); }} onRetry={() => {}} />
        </div>
        <aside id="rail" className="rail flex min-w-0 flex-col gap-2.5" aria-label="Waiting decisions and drive context">
          <WaitingList decisions={decisions} selectedDecisionId={active?.id ?? null} hasRetainedAnswer={Boolean(ret)} onSelect={(id) => { setSel(id); setRet(null); setNotice(null); }} />
          <DriveContext drive={data.drive} loading={false} error={null} />
        </aside>
      </main>
    </PageLinkProvider>
  </>);
}

export function DashboardApp() {
  const board = useBoard();
  const hasOtherWaiting = board.drives.some((d) => d.id !== board.selectedDriveId && isPositiveInt(d.waiting));
  const hideWaiting = Boolean(board.drivesError || board.driveError || (!board.drivesLoading && board.drives.length === 0));
  const driveId = board.selectedDriveId ?? "";
  const driveName = nonEmptyText(board.driveData?.name) || nonEmptyText(board.drives.find((d) => d.id === driveId)?.name) || driveId;
  const drivePaused = isDrivePaused(board.driveData);
  const questions = board.driveData?.questions ?? [];
  const questionsCtrl = useScopedQuestions(driveId, board.postAct, board.refreshContext, board.driveData, drivePaused);
  const itemTitles = React.useMemo(() => {
    const map = new Map<string, string>();
    const d = board.driveData;
    const rows: readonly { id?: unknown; about?: unknown; approval?: unknown; title?: unknown }[] = [
      ...board.waitingDecisions, ...(board.activeDecision ? [board.activeDecision] : []),
      ...(d?.past_decisions ?? []), ...(d?.running ?? []), ...(d?.work ?? []), ...(d?.approvals ?? []),
    ];
    for (const r of rows) {
      const title = nonEmptyText(r.title);
      if (!title) continue;
      for (const k of [r.id, r.about, r.approval].map(nonEmptyText)) if (k && !map.has(k)) map.set(k, title);
    }
    return map;
  }, [board.activeDecision, board.driveData, board.waitingDecisions]);
  const resolveTitle = React.useCallback((id: string) => itemTitles.get(id) ?? id, [itemTitles]);
  const canAskQuestions = Boolean(board.route.kind === "drive" && driveId && board.driveData && !board.drivesError && !board.driveError && !board.driveLoading);
  const activeItemId = canAskQuestions && board.activeDecision ? board.activeDecision.id : null;
  const activeItemTitle = activeItemId ? (nonEmptyText(board.activeDecision?.title) || activeItemId) : "";
  const openItemQuestion = canAskQuestions && !drivePaused
    ? (target: { about: string | null; title?: string }) => questionsCtrl.openComposer(target, target.about !== activeItemId)
    : undefined;

  const singlePane = (label: string, body: React.ReactNode) => (<>
    <section id="decision-panel" className="panel decision-panel flex min-w-0 flex-col gap-1.5 sm:gap-2.5" aria-label={label}>{body}</section>
    <aside id="rail" className="rail" aria-label="Waiting decisions and drive context" hidden />
  </>);

  return (
    <>
      <DriveHeader {...board.headerProps} />
      <KeyboardShortcuts board={board} />

      <PageLinkProvider onOpenPage={board.openLinkedPage}>
      <main id="workspace" className={WORKSPACE_CLS}>
        {board.route.kind === "approval" ? singlePane("Selected decision", (
          <ApprovalView
            driveId={board.approval?.driveId ?? ""} approval={board.approval?.data ?? null} loading={board.approval?.loading ?? true}
            errorStatus={board.approval?.status ?? null} notice={board.approval?.notice ?? null} authorized={board.approval?.hasToken ?? false}
            delivered={Boolean(board.approval?.deliveredAt)} undoUntil={board.approval?.undoUntil} nowSec={board.approval?.serverNow ?? board.nowSec}
            onApprove={board.postApproval} onUndo={board.undoApproval} onStale={(msg) => { void board.reloadApproval(msg); }}
          />
        )) : board.route.kind === "page" ? singlePane("Linked page", (
          <LinkedPageView
            driveId={board.linkedPage?.driveId ?? driveId} driveName={driveName} pageId={board.linkedPage?.pageId ?? ""}
            page={board.linkedPage?.data ?? null} loading={board.linkedPage?.loading ?? true}
            errorStatus={board.linkedPage?.status ?? null} error={board.linkedPage?.error ?? null} onRetry={board.retryLinkedPage}
          />
        )) : board.route.kind === "drives" ? singlePane("Drives", (
          <DriveListView
            drives={board.drives} loading={board.drivesLoading} error={board.drivesError}
            onSelectDrive={(id) => { void board.selectDrive(id); }} onRetry={() => { void board.reloadDrives(); }}
          />
        )) : board.route.kind === "resolve" ? singlePane("Saved link", (
          <ResolvedLinkView
            loading={board.resolvedLink?.loading ?? true} status={board.resolvedLink?.status ?? null}
            error={board.resolvedLink?.error ?? null} targetId={board.resolvedLink?.targetId ?? ""} onRetry={board.retryResolvedLink}
          />
        )) : (
          <>
            <div className="flex min-w-0 flex-col gap-1.5 sm:gap-2.5">
              {board.focusedItem && board.focusedItem.driveId === driveId && (
                <FocusedItemBanner item={board.focusedItem} onDismiss={board.dismissFocusedItem} />
              )}
              <DecisionPanel
                decision={board.activeDecision} retainedAnswer={board.retainedAnswer} notice={board.notice}
                pendingRetry={board.pendingRetry} inFlight={board.inFlight} loading={board.drivesLoading || board.driveLoading}
                hasDrives={board.drives.length > 0} hasOtherWaitingDrives={hasOtherWaiting} drivesError={board.drivesError}
                driveError={board.driveError} focusToken={board.focusTitleSeq} receiptScrollToken={board.scrollReceiptSeq} nowSec={board.nowSec}
                footer={activeItemId ? <ItemQuestionsSection driveId={driveId} itemId={activeItemId} itemTitle={activeItemTitle} questions={questions} controller={questionsCtrl} /> : null}
                onAnswer={(_id, _optId, opt) => { if (board.activeDecision) void board.submitAnswer(board.activeDecision, opt); }}
                onUndo={() => { void board.undoAnswer(); }} onRetry={() => { void board.retryAnswer(); }}
                onRefreshDrive={() => { void board.dismissRetryAndRefresh(); }}
                onRetryLoad={() => { if (board.drivesError) void board.reloadDrives(); else if (board.selectedDriveId) void board.selectDrive(board.selectedDriveId); }}
              />
            </div>
            <aside id="rail" className="rail flex min-w-0 flex-col gap-2.5" aria-label="Waiting decisions and drive context">
              <WaitingList
                decisions={board.waitingDecisions} selectedDecisionId={board.selectedDecisionId} hasRetainedAnswer={Boolean(board.retainedAnswer)}
                loading={board.drivesLoading || board.driveLoading} busy={Boolean(board.inFlight)} hidden={hideWaiting} onSelect={board.selectDecision}
              />
              <DriveContext drive={board.driveData} loading={board.driveLoading} error={board.driveError} highlightedItemId={board.focusedItem?.driveId === driveId ? board.focusedItem.id : null} onAsk={board.postAct} onStop={board.postAct} onAskItem={openItemQuestion} onRefreshDrive={board.refreshContext} />
              <QuestionsCard driveId={driveId} driveName={driveName} activeItemId={activeItemId} questions={questions} controller={questionsCtrl} resolveTitle={resolveTitle} hidden={!canAskQuestions} />
            </aside>
          </>
        )}
      </main>
      </PageLinkProvider>
    </>
  );
}

export function bootApp(
  doc: Pick<Document, "getElementById">,
  mountNode: HTMLElement,
  opts: { startBoot?: typeof startBoardBoot; render?: (node: React.ReactElement) => void; ensurePage?: () => Promise<void> } = {},
): "standalone" | "preview" | "dashboard" {
  const renderInto = opts.render ?? ((el: React.ReactElement) => {
    const root = createRoot(mountNode);
    flushSync(() => { root.render(el); });
  });
  const embedded = readStandalonePage(doc);
  if (embedded.found) {
    const ensure = opts.ensurePage ?? ensureCcPageDefined;
    void ensure().then(() => {
      renderInto(<StandalonePageApp page={embedded.page} error={embedded.error} />);
    });
    return "standalone";
  }
  const preview = readOfflinePreview(doc);
  if (preview.found) {
    void (opts.ensurePage ?? ensureCcPageDefined)().then(() => {
      renderInto(<PreviewApp data={preview.data} error={preview.error} />);
    });
    return "preview";
  }
  void (opts.ensurePage ?? ensureCcPageDefined)();
  const boot = (opts.startBoot ?? startBoardBoot)();
  if (typeof window !== "undefined") window.__ccuPerf = { bootMs: boot?.t0 ?? null, appStartMs: APP_START_MS, mountEndMs: 0 };
  const mount = () => {
    renderInto(<DashboardApp />);
    if (typeof window !== "undefined" && window.__ccuPerf) window.__ccuPerf.mountEndMs = performance.now();
  };
  if (boot) {
    let done = false;
    const go = () => { if (!done) { done = true; mount(); } };
    const timer = setTimeout(go, 120);
    void boot.readyP.finally(() => { clearTimeout(timer); go(); });
  } else {
    mount();
  }
  return "dashboard";
}

if (typeof document !== "undefined") {
  const mountNode = document.getElementById("root");
  if (mountNode) bootApp(document, mountNode);
}
