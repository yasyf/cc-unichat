import * as React from "react";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "cn";
import { formatTimestampSec } from "../types";

export const ITEM_CLS = "flex min-w-0 flex-col gap-1.5 rounded-md border border-border bg-secondary px-2.5 py-2";
export const ROW_CLS = "flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 gap-y-1";
export const LIST_CLS = "m-0 flex list-none flex-col p-0";

export const badgeVariants = cva(
  "inline-flex shrink-0 items-center justify-center rounded-full border px-2.5 py-0.5 text-xs font-semibold leading-tight whitespace-nowrap transition-colors",
  {
    variants: {
      variant: {
        default: "border-transparent bg-primary text-primary-foreground",
        secondary: "badge badge-secondary border-border bg-secondary text-secondary-foreground",
        destructive: "border-transparent bg-destructive text-destructive-foreground",
        outline: "border-border text-foreground",
        ok: "badge badge-ok border-emerald-300 bg-emerald-50 text-emerald-800 dark:border-emerald-800 dark:bg-emerald-950/60 dark:text-emerald-200",
        fail: "badge badge-fail border-destructive/40 bg-destructive/10 text-destructive",
        waiting: "badge badge-warn border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
      },
    },
    defaultVariants: {
      variant: "default",
    },
  },
);

const OK_RE = /^(green|pass|passing|passed|success|approved|ready|ok|done|merged)$/i;
const FAIL_RE = /^(red|fail|failing|failed|error|rejected|blocked|changes[ _]requested|lost|unstarted)$/i;
const WARN_RE = /^(pending|running|queued|waiting|needed|requested|yellow|amber|stopped)$/i;

export function statusVariant(value: string): "ok" | "fail" | "waiting" | "secondary" {
  return OK_RE.test(value) ? "ok" : FAIL_RE.test(value) ? "fail" : WARN_RE.test(value) ? "waiting" : "secondary";
}

export function TimeNote({ sec, prefix, className }: { sec: number | null | undefined; prefix?: string; className: string }) {
  const fmt = formatTimestampSec(sec);
  return fmt ? <time className={className} dateTime={fmt.iso}>{prefix ? `${prefix} ${fmt.label}` : fmt.label}</time> : null;
}

export function ChevronIcon({ expanded, className = "size-4 text-muted-foreground" }: { expanded: boolean; className?: string }) {
  return (
    <svg className={cn("shrink-0 transition-transform", className, expanded && "rotate-180")} aria-hidden="true" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
      <path d="M4 6l4 4 4-4" />
    </svg>
  );
}

export function Badge({
  className,
  variant = "default",
  ...props
}: React.ComponentProps<"span"> & VariantProps<typeof badgeVariants>) {
  return (
    <span
      data-slot="badge"
      data-variant={variant}
      className={cn(badgeVariants({ variant }), className)}
      {...props}
    />
  );
}
