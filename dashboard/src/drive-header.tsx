import * as React from "react";
import { Badge, Button, Card, Collapsible, CollapsibleContent, CollapsibleTrigger } from "./ui";
import {
  isDriveActive,
  isPositiveInt,
  nonEmptyText,
  partitionDrives,
  resolveHeaderState,
  type DriveHeaderProps,
  type DriveSummaryItem,
} from "./types";

function ChevronIcon({ expanded }: { expanded: boolean }) {
  return (
    <svg
      className={`switcher-chevron size-4 shrink-0 text-muted-foreground transition-transform ${expanded ? "rotate-180" : ""}`}
      aria-hidden="true"
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.6"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <path d="M4 6l4 4 4-4" />
    </svg>
  );
}

function SwitcherOption({
  drive,
  selected,
  isOlderTag = false,
  onPick,
}: {
  drive: DriveSummaryItem;
  selected: boolean;
  isOlderTag?: boolean;
  onPick: (driveId: string) => void;
}) {
  const hasWaiting = isPositiveInt(drive.waiting);
  const isFinished = !isDriveActive(drive);
  return (
    <Button
      type="button"
      variant="ghost"
      className="switcher-option h-auto min-h-11 w-full justify-between px-2.5 py-2 text-left text-[0.9375rem] font-medium whitespace-normal aria-[current=true]:border-input aria-[current=true]:bg-secondary aria-[current=true]:font-semibold"
      data-drive-id={drive.id}
      aria-current={selected ? "true" : undefined}
      onClick={(ev) => {
        ev.stopPropagation();
        onPick(drive.id);
      }}
    >
      <span className="switcher-option-name min-w-0 flex-1 break-words">
        {nonEmptyText(drive.name) || drive.id}
      </span>
      {(hasWaiting || isOlderTag) && (
        <span className="switcher-option-meta inline-flex shrink-0 items-center gap-1.5">
          {hasWaiting && isFinished && (
            <Badge variant="secondary">{nonEmptyText(drive.state) || "Finished"}</Badge>
          )}
          {hasWaiting ? (
            <Badge variant="waiting">{drive.waiting} waiting</Badge>
          ) : (
            <Badge variant="secondary">Older</Badge>
          )}
        </span>
      )}
    </Button>
  );
}

export interface DriveSwitcherMenuProps {
  drives: readonly DriveSummaryItem[];
  selectedDriveId: string | null;
  open: boolean;
  showOlder: boolean;
  onShowOlderChange: (open: boolean) => void;
  onPick: (driveId: string) => void;
}

export function DriveSwitcherMenu({
  drives,
  selectedDriveId,
  open,
  showOlder,
  onShowOlderChange,
  onPick,
}: DriveSwitcherMenuProps) {
  const { waiting, active, older } = partitionDrives(drives);
  const selectedOlder = older.find((d) => d.id === selectedDriveId) ?? null;
  const olderBtnCount = showOlder ? older.length : older.filter((d) => d.id !== selectedDriveId).length;

  return (
    <Card
      id="drive-switcher-menu"
      role="region"
      aria-label="Switch drive"
      hidden={!open}
      className="switcher-menu absolute inset-x-0 top-[calc(100%+0.375rem)] z-30 max-h-[min(65vh,24rem)] gap-1 overflow-y-auto p-1.5 shadow-lg"
    >
      {open && (
        <>
          {[...waiting, ...active].map((drv) => (
            <SwitcherOption key={drv.id} drive={drv} selected={drv.id === selectedDriveId} onPick={onPick} />
          ))}
          {!showOlder && selectedOlder && (
            <SwitcherOption drive={selectedOlder} selected isOlderTag onPick={onPick} />
          )}
          {olderBtnCount > 0 && (
            <Collapsible open={showOlder} onOpenChange={onShowOlderChange}>
              <CollapsibleTrigger asChild>
                <Button
                  id="switcher-older-btn"
                  type="button"
                  variant="ghost"
                  className="switcher-older-btn mt-0.5 h-auto min-h-11 w-full justify-between rounded-sm border-t border-border px-2.5 py-2 text-sm font-semibold text-muted-foreground"
                  onClick={(ev) => ev.stopPropagation()}
                >
                  <span>Older ({olderBtnCount})</span>
                  <ChevronIcon expanded={showOlder} />
                </Button>
              </CollapsibleTrigger>
              <CollapsibleContent id="switcher-older-list" className="switcher-older-list flex flex-col gap-1 pt-0.5">
                {older.map((drv) => (
                  <SwitcherOption key={drv.id} drive={drv} selected={drv.id === selectedDriveId} onPick={onPick} />
                ))}
              </CollapsibleContent>
            </Collapsible>
          )}
        </>
      )}
    </Card>
  );
}

export function DriveHeader({
  drives,
  drivesLoading,
  selectedDriveId,
  driveData,
  busy = false,
  titleOverride = null,
  hideStatusBadges = false,
  onSelectDrive,
  onRefresh,
}: DriveHeaderProps) {
  const [switcherOpen, setSwitcherOpen] = React.useState(false);
  const [showOlder, setShowOlder] = React.useState(false);
  const fieldRef = React.useRef<HTMLDivElement>(null);
  const triggerRef = React.useRef<HTMLButtonElement>(null);
  const canOpen = drives.length > 0 && !busy;
  const menuOpen = switcherOpen && canOpen;

  React.useEffect(() => {
    setSwitcherOpen(false);
    setShowOlder(false);
  }, [selectedDriveId]);

  React.useEffect(() => {
    if (!canOpen && (switcherOpen || showOlder)) {
      setSwitcherOpen(false);
      setShowOlder(false);
    }
  }, [canOpen, switcherOpen, showOlder]);

  React.useEffect(() => {
    if (!menuOpen) return;
    const onDocClick = (ev: MouseEvent) => {
      const field = fieldRef.current;
      const path = typeof ev.composedPath === "function" ? ev.composedPath() : [];
      if (!field || (!path.includes(field) && !(ev.target instanceof Node && field.contains(ev.target)))) {
        setSwitcherOpen(false);
        setShowOlder(false);
      }
    };
    const onKeyDown = (ev: KeyboardEvent) => {
      if (ev.key === "Escape") {
        setSwitcherOpen(false);
        setShowOlder(false);
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("click", onDocClick);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("click", onDocClick);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [menuOpen]);

  const activeSummary = drives.find((d) => d.id === selectedDriveId) ?? null;
  const driveName =
    nonEmptyText(titleOverride) ||
    nonEmptyText(driveData?.name) ||
    nonEmptyText(activeSummary?.name) ||
    (drivesLoading ? "Loading drive…" : "Private preview");
  const headerState = resolveHeaderState(driveData, activeSummary);
  const waitingNum = Array.isArray(driveData?.decisions)
    ? driveData.decisions.length
    : typeof activeSummary?.waiting === "number" && Number.isFinite(activeSummary.waiting)
      ? activeSummary.waiting
      : null;

  const currentDrv = activeSummary ?? drives[0] ?? null;
  const switcherText = !currentDrv
    ? drivesLoading
      ? "Loading…"
      : "No drives"
    : (() => {
        const label = nonEmptyText(currentDrv.name) || currentDrv.id;
        const w = waitingNum ?? (isPositiveInt(currentDrv.waiting) ? currentDrv.waiting : 0);
        return w > 0 ? `${label} (${w} waiting)` : label;
      })();

  const handlePick = (driveId: string) => {
    setSwitcherOpen(false);
    setShowOlder(false);
    if (driveId !== selectedDriveId) onSelectDrive(driveId);
    triggerRef.current?.focus();
  };

  return (
    <header className="drive-header border-b border-border bg-card">
      <div className="container mx-auto flex w-full max-w-[66rem] flex-col gap-1 px-2.5 py-1.5 sm:gap-2 sm:px-4 sm:py-2 md:flex-row md:items-center md:justify-between">
        <div className="drive-identity min-w-0">
          <div className="drive-title-row flex min-w-0 flex-wrap items-center gap-1.5 sm:gap-2">
            <h1 id="drive-name" className="drive-name m-0 text-[0.9375rem] font-semibold leading-tight tracking-tight break-words sm:text-[1.1875rem]">
              {driveName}
            </h1>
            <Badge
              id="drive-state"
              variant="secondary"
              data-active={headerState ? (headerState.active ? "true" : "false") : undefined}
              hidden={hideStatusBadges || !headerState}
            >
              {headerState?.text ?? ""}
            </Badge>
            <Badge
              id="drive-waiting"
              variant={waitingNum && waitingNum > 0 ? "waiting" : "secondary"}
              hidden={hideStatusBadges || waitingNum === null}
            >
              {waitingNum === null ? "" : `${waitingNum} waiting`}
            </Badge>
          </div>
        </div>

        <div className="drive-controls relative flex w-full items-center gap-2 md:w-auto" hidden={hideStatusBadges}>
          <div ref={fieldRef} className="switcher-field flex min-w-0 flex-1 items-center gap-2">
            <span id="switcher-label" className="switcher-label sr-only shrink-0 text-[0.8125rem] font-medium text-muted-foreground sm:not-sr-only">
              Drive
            </span>
            <div className="switcher-wrap min-w-0 flex-1 md:min-w-64">
              <Button
                ref={triggerRef}
                id="drive-switcher"
                type="button"
                variant="outline"
                className="drive-select switcher-trigger h-auto min-h-11 w-full justify-between px-3 py-2 text-left text-[0.9375rem]"
                aria-labelledby="switcher-label drive-switcher-text"
                aria-haspopup="true"
                aria-expanded={menuOpen}
                aria-controls="drive-switcher-menu"
                disabled={!canOpen}
                onClick={(ev) => {
                  ev.stopPropagation();
                  if (!canOpen) return;
                  setSwitcherOpen((was) => {
                    if (was) setShowOlder(false);
                    return !was;
                  });
                }}
              >
                <span id="drive-switcher-text" className="switcher-trigger-text min-w-0 truncate">
                  {switcherText}
                </span>
                <ChevronIcon expanded={menuOpen} />
              </Button>
              <DriveSwitcherMenu
                drives={drives}
                selectedDriveId={selectedDriveId}
                open={menuOpen}
                showOlder={showOlder}
                onShowOlderChange={setShowOlder}
                onPick={handlePick}
              />
            </div>
          </div>
          <Button
            id="refresh-btn"
            type="button"
            variant="outline"
            size="sm"
            className="min-h-11"
            aria-label="Refresh drive"
            disabled={busy || drivesLoading}
            onClick={() => {
              if (busy) return;
              setSwitcherOpen(false);
              setShowOlder(false);
              onRefresh();
            }}
          >
            Refresh
          </Button>
        </div>
      </div>
    </header>
  );
}
