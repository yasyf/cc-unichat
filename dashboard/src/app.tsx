import * as React from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { ItemQuestionsSection, normalizeQuestions, QuestionsCard, useScopedQuestions } from "./actions";
import { Blocks, PageLinkProvider, type LinkMap, type PageBlock } from "./blocks";
import { ApprovalView, DriveContext } from "./context";
import { DecisionPanel, LinkedPageView, renderCustomTrial, WaitingList, type InFlightAction as PanelInFlight } from "./decision";
import { DriveHeader } from "./drive-header";
import { KeyboardShortcuts, type QuestionComposerHandle } from "./shortcuts";
import { isDrivePaused, isPositiveInt, nonEmptyText } from "./types";
import { useBoard, type UseBoardOptions } from "./use-board";

export function renderBlocks(blocks: readonly PageBlock[], opts?: { links?: LinkMap | null }): DocumentFragment {
  const host = document.createElement("div");
  const root = createRoot(host);
  flushSync(() => {
    root.render(<Blocks blocks={blocks} links={opts?.links ?? null} renderCustom={renderCustomTrial} />);
  });
  const frag = document.createDocumentFragment();
  for (const child of Array.from(host.childNodes)) frag.appendChild(child.cloneNode(true));
  root.unmount();
  return frag;
}

export function DashboardApp(options: UseBoardOptions = {}) {
  const board = useBoard(options);
  const retainedForPanel = React.useMemo(
    () => (board.retainedAnswer ? { ...board.retainedAnswer, decision: board.activeDecision } : null),
    [board.retainedAnswer, board.activeDecision],
  );
  const panelInFlight: PanelInFlight | null =
    board.inFlight?.kind === "answer"
      ? { kind: "answer", decisionId: board.inFlight.payload.id, optionId: board.inFlight.payload.option_id }
      : board.inFlight?.kind === "undo"
        ? { kind: "undo", decisionId: board.inFlight.id, answerSeq: board.inFlight.answer_seq }
        : null;
  const pendingRetry =
    board.pendingRetry && board.pendingRetry.payload.drive === board.selectedDriveId
      ? { decisionId: board.pendingRetry.payload.id, optionId: board.pendingRetry.payload.option_id }
      : null;
  const hasOtherWaiting = board.drives.some((d) => d.id !== board.selectedDriveId && isPositiveInt(d.waiting));
  const hideWaiting = Boolean(board.drivesError || board.driveError || (!board.drivesLoading && board.drives.length === 0));
  const driveId = board.selectedDriveId ?? "";
  const driveName = nonEmptyText(board.driveData?.name) || nonEmptyText(board.drives.find((d) => d.id === driveId)?.name) || driveId;
  const drivePaused = isDrivePaused(board.driveData);
  const questions = React.useMemo(() => normalizeQuestions(board.driveData?.questions), [board.driveData?.questions]);
  const questionsCtrl = useScopedQuestions(driveId, board.askQuestion, board.refreshContext, board.driveData, drivePaused);
  const itemTitles = React.useMemo(() => {
    const map = new Map<string, string>();
    const add = (id: unknown, title: unknown) => { const k = nonEmptyText(id), v = nonEmptyText(title); if (k && v && !map.has(k)) map.set(k, v); };
    for (const d of board.waitingDecisions) add(d.id, d.title);
    if (board.activeDecision) add(board.activeDecision.id, board.activeDecision.title);
    for (const p of board.driveData?.past_decisions ?? []) add(p.id, p.title);
    for (const r of board.driveData?.running ?? []) { add(r.id, r.title); add(r.about, r.title); }
    for (const q of board.driveData?.queued_stoppable ?? []) add(q.task, q.title);
    for (const a of board.driveData?.approvals ?? []) { add(a.id, a.title); add(a.approval, a.title); }
    return map;
  }, [board.activeDecision, board.driveData, board.waitingDecisions]);
  const resolveTitle = React.useCallback((id: string) => itemTitles.get(id) ?? id, [itemTitles]);
  const canAskQuestions = Boolean(board.route.kind === "drive" && driveId && board.driveData && !board.drivesError && !board.driveError && !board.driveLoading);
  const activeItemId = canAskQuestions && board.activeDecision ? board.activeDecision.id : null;
  const activeItemTitle = activeItemId ? (nonEmptyText(board.activeDecision?.title) || activeItemId) : "";

  const questionComposer: QuestionComposerHandle = {
    open: () => {
      if (!canAskQuestions || drivePaused) return false;
      const ctxEl = document.activeElement instanceof Element
        ? document.activeElement.closest("#context-card [data-pr-id], #context-card [data-decision-id], #context-card [data-task-id], #context-card [data-about]")
        : null;
      const ctxId = ctxEl
        ? nonEmptyText(ctxEl.getAttribute("data-pr-id") || ctxEl.getAttribute("data-decision-id") || ctxEl.getAttribute("data-task-id") || ctxEl.getAttribute("data-about"))
        : "";
      if (ctxId) {
        questionsCtrl.openComposer({ about: ctxId, title: resolveTitle(ctxId) }, ctxId !== activeItemId);
        return true;
      }
      questionsCtrl.openComposer(activeItemId ? { about: activeItemId, title: activeItemTitle } : null, false);
      return true;
    },
    close: () => questionsCtrl.closeOpen(),
  };

  return (
    <>
      <div className="preview-banner border-b border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]" role="region" aria-label="Preview notice">
        <div className="container preview-banner-inner mx-auto flex min-h-[1.625rem] w-full max-w-[66rem] items-center gap-2 px-2.5 py-0.5 sm:min-h-[1.875rem] sm:px-4 sm:py-1">
          <svg className="preview-icon size-4 shrink-0" aria-hidden="true" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
            <rect x="3.25" y="7.25" width="9.5" height="6.5" rx="1.5" />
            <path d="M5.5 7.25V5.25a2.5 2.5 0 0 1 5 0v2" />
          </svg>
          <p className="preview-banner-text m-0 text-[0.78125rem] font-semibold tracking-tight sm:text-[0.8125rem]">
            Private preview — answers stay here
          </p>
        </div>
      </div>

      <DriveHeader {...board.headerProps} />
      <KeyboardShortcuts board={board} composer={questionComposer} />

      <PageLinkProvider onOpenPage={board.openLinkedPage}>
      <main id="workspace" className="container workspace mx-auto grid w-full max-w-[66rem] grid-cols-1 items-start gap-2 px-2.5 pt-1.5 pb-5 sm:gap-3.5 sm:px-4 sm:pt-3 sm:pb-8 min-[860px]:grid-cols-[minmax(0,1fr)_19.5rem] min-[860px]:gap-5">
        {board.route.kind === "approval" ? (
          <>
            <section id="decision-panel" className="panel decision-panel flex min-w-0 flex-col gap-1.5 sm:gap-2.5" aria-label="Selected decision">
              <ApprovalView
                driveId={board.approval?.driveId ?? ""}
                approval={board.approval?.data ?? null}
                loading={board.approval?.loading ?? true}
                errorStatus={board.approval?.status ?? null}
                notice={board.approval?.notice ?? null}
                authorized={board.approval?.hasToken ?? false}
                onApprove={board.postApproval}
                onStale={(msg) => { void board.reloadApproval(msg); }}
              />
            </section>
            <aside id="rail" className="rail" aria-label="Waiting decisions and drive context" hidden />
          </>
        ) : board.route.kind === "page" ? (
          <>
            <section id="decision-panel" className="panel decision-panel flex min-w-0 flex-col gap-1.5 sm:gap-2.5" aria-label="Linked page">
              <LinkedPageView
                driveId={board.linkedPage?.driveId ?? driveId}
                driveName={driveName}
                pageId={board.linkedPage?.pageId ?? ""}
                page={board.linkedPage?.data ?? null}
                loading={board.linkedPage?.loading ?? true}
                errorStatus={board.linkedPage?.status ?? null}
                error={board.linkedPage?.error ?? null}
                onRetry={board.retryLinkedPage}
              />
            </section>
            <aside id="rail" className="rail" aria-label="Waiting decisions and drive context" hidden />
          </>
        ) : (
          <>
            <DecisionPanel
              decision={board.activeDecision}
              retainedAnswer={retainedForPanel}
              notice={board.notice}
              pendingRetry={pendingRetry}
              inFlight={panelInFlight}
              loading={board.drivesLoading || board.driveLoading}
              hasDrives={board.drives.length > 0}
              hasOtherWaitingDrives={hasOtherWaiting}
              drivesError={board.drivesError}
              driveError={board.driveError}
              focusToken={board.focusTitleSeq}
              receiptScrollToken={board.scrollReceiptSeq}
              footer={activeItemId ? (
                <ItemQuestionsSection
                  driveId={driveId} itemId={activeItemId} itemTitle={activeItemTitle}
                  questions={questions} controller={questionsCtrl}
                />
              ) : null}
              onAnswer={(_id, _optId, opt) => { if (board.activeDecision) void board.submitAnswer(board.activeDecision, opt); }}
              onUndo={() => { void board.undoAnswer(); }}
              onRetry={() => { void board.retryAnswer(); }}
              onRefreshDrive={() => { void board.dismissRetryAndRefresh(); }}
              onRetryLoad={() => {
                if (board.drivesError) void board.reloadDrives();
                else if (board.selectedDriveId) void board.selectDrive(board.selectedDriveId);
              }}
            />
            <aside id="rail" className="rail flex min-w-0 flex-col gap-2.5" aria-label="Waiting decisions and drive context">
              <WaitingList
                decisions={board.waitingDecisions}
                selectedDecisionId={board.selectedDecisionId}
                hasRetainedAnswer={Boolean(board.retainedAnswer)}
                loading={board.drivesLoading || board.driveLoading}
                busy={Boolean(board.inFlight)}
                hidden={hideWaiting}
                onSelect={board.selectDecision}
              />
              <DriveContext drive={board.driveData} loading={board.driveLoading} error={board.driveError} onAsk={board.askCoordinator} onStop={board.stopWorker} onRefreshDrive={board.refreshContext} />
              <QuestionsCard
                driveId={driveId} driveName={driveName} activeItemId={activeItemId}
                questions={questions} controller={questionsCtrl} resolveTitle={resolveTitle}
                hidden={!canAskQuestions}
              />
            </aside>
          </>
        )}
      </main>
      </PageLinkProvider>
    </>
  );
}

export function mountDashboard(container: HTMLElement, options: UseBoardOptions = {}): () => void {
  const root = createRoot(container);
  root.render(<DashboardApp {...options} />);
  return () => root.unmount();
}

if (typeof document !== "undefined") {
  const mountNode = document.getElementById("root");
  if (mountNode) mountDashboard(mountNode);
}
