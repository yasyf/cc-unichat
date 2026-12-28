export interface DriveSummaryItem {
  id: string;
  name?: string | null;
  state?: string | null;
  active?: boolean | null;
  waiting?: number | null;
}

export interface DriveData extends DriveSummaryItem {
  decisions?: readonly { id: string }[] | null;
}

export interface DrivePartition {
  waiting: DriveSummaryItem[];
  active: DriveSummaryItem[];
  older: DriveSummaryItem[];
}

export interface DriveHeaderProps {
  drives: readonly DriveSummaryItem[];
  drivesLoading: boolean;
  selectedDriveId: string | null;
  driveData: DriveData | null;
  busy?: boolean;
  titleOverride?: string | null;
  hideStatusBadges?: boolean;
  onSelectDrive: (driveId: string) => void;
  onRefresh: () => void;
}

export function nonEmptyText(v: unknown): string {
  return typeof v === "string" ? v.trim() : "";
}

export function isPositiveInt(v: unknown): v is number {
  return typeof v === "number" && Number.isFinite(v) && Number.isInteger(v) && v > 0;
}

export function isDriveActive(drv: DriveSummaryItem | null | undefined): boolean {
  return Boolean(drv) && (typeof drv?.active === "boolean" ? drv.active : true);
}

export function partitionDrives(drives: readonly DriveSummaryItem[]): DrivePartition {
  const waiting: DriveSummaryItem[] = [];
  const active: DriveSummaryItem[] = [];
  const older: DriveSummaryItem[] = [];
  for (const drv of drives) {
    if (isPositiveInt(drv.waiting)) waiting.push(drv);
    else if (isDriveActive(drv)) active.push(drv);
    else older.push(drv);
  }
  return { waiting, active, older };
}

export function pickDefaultDriveId(drives: readonly DriveSummaryItem[]): string | null {
  if (drives.length === 0) return null;
  const { waiting, active, older } = partitionDrives(drives);
  return waiting[0]?.id ?? active[0]?.id ?? older[0]?.id ?? drives[0].id;
}

export function resolveHeaderState(
  driveData: DriveData | null,
  summary: DriveSummaryItem | null,
): { text: string; active: boolean } | null {
  const source = driveData ?? summary;
  const text = nonEmptyText(source?.state);
  return text ? { text, active: isDriveActive(source) } : null;
}
