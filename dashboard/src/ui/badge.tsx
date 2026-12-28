import * as React from "react";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "cn";

export const badgeVariants = cva(
  "inline-flex shrink-0 items-center justify-center rounded-full border px-2.5 py-0.5 text-xs font-semibold leading-tight whitespace-nowrap transition-colors",
  {
    variants: {
      variant: {
        default: "border-transparent bg-primary text-primary-foreground",
        secondary: "border-border bg-secondary text-secondary-foreground",
        destructive: "border-transparent bg-destructive text-destructive-foreground",
        outline: "border-border text-foreground",
        waiting: "border-[var(--warn-border)] bg-[var(--warn-bg)] text-[var(--warn-fg)]",
      },
    },
    defaultVariants: {
      variant: "default",
    },
  },
);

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
