import * as React from "react";
import { flushSync } from "react-dom";
import { createRoot } from "react-dom/client";
import { Blocks, RichText, type LinkMap, type PageBlock } from "./blocks";
import { ApprovalView, DriveContext } from "./context";
import {
  DecisionPanel,
  WaitingList,
  type InFlightAction as PanelInFlight,
  type RenderBlocksOptions,
} from "./decision";
import { DriveHeader } from "./drive-header";
import { KeyboardShortcuts, type OpenQuestionHook } from "./shortcuts";
import { TrialFrame, type TrialBlock } from "./trial";
import { isPositiveInt } from "./types";
import { useBoard, type UseBoardOptions } from "./use-board";

export { CoordinatorAsk, StopWorkerControl, type ActionResult, type AskPayload, type StopPayload } from "./actions";
export { Activity, fetchHistoryPage, hasActivity, historyUrl, mergeActivity, nextHistoryCursor, normalizeActivity, type ActivityItem, type ActivityMomentInput, type ActivityProps } from "./activity";
export { Blocks, RichText, hasLinkMap, mergeLinkMaps, resolveLinkTarget, resolveSafeHref } from "./blocks";
export { ApprovalView, DecisionBlockers, DriveContext, driveSpendUrl, fetchDriveSpend, normalizeSpend } from "./context";
export { FinishedWorkers, RunSteps, buildRunsUrl, buildStepsUrl, fetchFinishedRuns, fetchRunSteps } from "./run-steps";
export { DecisionPanel, WaitingList } from "./decision";
export { DriveHeader, DriveSwitcherMenu, type DriveSwitcherMenuProps } from "./drive-header";
export { CUSTOM_CSP, TrialFrame, trialDocument, type TrialAssets, type TrialBlock, type TrialFrameProps } from "./trial";
export * from "./types";
export * from "./shortcuts";
export * from "./ui";
export * from "./use-board";

const renderCustomTrial = (block: PageBlock): React.ReactNode => <TrialFrame block={block as TrialBlock} />;
const renderBlocksNode = (blocks: readonly PageBlock[], opts?: RenderBlocksOptions): React.ReactNode => (
  <Blocks blocks={blocks} links={opts?.links ?? null} renderCustom={renderCustomTrial} />
);
const renderRichTextNode = (text: string, links?: LinkMap | null): React.ReactNode => (
  <RichText text={text} links={links ?? null} />
);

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

export function DashboardApp(options: UseBoardOptions & { onOpenQuestion?: OpenQuestionHook } = {}) {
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
              renderBlocks={renderBlocksNode}
              renderRichText={renderRichTextNode}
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
            </aside>
          </>
        )}
      </main>
      <KeyboardShortcuts board={board} onOpenQuestion={options.onOpenQuestion} />
    </>
  );
}

export function mountDashboard(container: HTMLElement, options: UseBoardOptions & { onOpenQuestion?: OpenQuestionHook } = {}): () => void {
  const root = createRoot(container);
  root.render(<DashboardApp {...options} />);
  return () => root.unmount();
}

if (typeof document !== "undefined") {
  const mountNode = document.getElementById("root") ?? document.getElementById("drive-header-root");
  if (mountNode) mountDashboard(mountNode);
}
