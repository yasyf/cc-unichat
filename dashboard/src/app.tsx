import * as React from "react";
import { createRoot } from "react-dom/client";
import { DriveHeader } from "./drive-header";
import { pickDefaultDriveId, type DriveData, type DriveSummaryItem } from "./types";

export { DriveHeader, DriveSwitcherMenu, type DriveSwitcherMenuProps } from "./drive-header";
export * from "./types";
export * from "./ui";

export interface DriveHeaderShellProps {
  busy?: boolean;
  onDriveChange?: (drive: DriveData | null) => void;
}

async function fetchJson<T>(url: string, signal?: AbortSignal): Promise<T | null> {
  const res = await fetch(url, { cache: "no-store", signal });
  if (!res.ok) return null;
  return (await res.json()) as T;
}

export function DriveHeaderShell({ busy = false, onDriveChange }: DriveHeaderShellProps) {
  const [drives, setDrives] = React.useState<DriveSummaryItem[]>([]);
  const [drivesLoading, setDrivesLoading] = React.useState(true);
  const [selectedDriveId, setSelectedDriveId] = React.useState<string | null>(null);
  const [driveData, setDriveData] = React.useState<DriveData | null>(null);
  const abortRef = React.useRef<AbortController | null>(null);

  const loadDrive = React.useCallback(
    async (driveId: string) => {
      abortRef.current?.abort();
      const ctrl = new AbortController();
      abortRef.current = ctrl;
      try {
        const data = await fetchJson<DriveData>(
          `/api/drives/${encodeURIComponent(driveId)}`,
          ctrl.signal,
        );
        if (ctrl.signal.aborted) return;
        setDriveData(data);
        onDriveChange?.(data);
      } catch (err) {
        if (err instanceof DOMException && err.name === "AbortError") return;
      }
    },
    [onDriveChange],
  );

  const loadDrives = React.useCallback(
    async (keepId: string | null) => {
      setDrivesLoading(true);
      try {
        const res = await fetchJson<{ drives?: DriveSummaryItem[] }>("/api/drives");
        const list = Array.isArray(res?.drives) ? res.drives : [];
        setDrives(list);
        const nextId =
          keepId && list.some((d) => d.id === keepId) ? keepId : pickDefaultDriveId(list);
        setSelectedDriveId(nextId);
        if (nextId) {
          await loadDrive(nextId);
        } else {
          setDriveData(null);
          onDriveChange?.(null);
        }
      } finally {
        setDrivesLoading(false);
      }
    },
    [loadDrive, onDriveChange],
  );

  React.useEffect(() => {
    void loadDrives(null);
    return () => abortRef.current?.abort();
  }, [loadDrives]);

  return (
    <DriveHeader
      drives={drives}
      drivesLoading={drivesLoading}
      selectedDriveId={selectedDriveId}
      driveData={driveData}
      busy={busy}
      onSelectDrive={(id) => {
        setSelectedDriveId(id);
        void loadDrive(id);
      }}
      onRefresh={() => {
        if (selectedDriveId) void loadDrive(selectedDriveId);
        else void loadDrives(null);
      }}
    />
  );
}

export function mountDriveHeader(
  container: HTMLElement,
  props: DriveHeaderShellProps = {},
): () => void {
  const root = createRoot(container);
  root.render(<DriveHeaderShell {...props} />);
  return () => root.unmount();
}

if (typeof document !== "undefined") {
  const mountNode = document.getElementById("drive-header-root");
  if (mountNode) mountDriveHeader(mountNode);
}
