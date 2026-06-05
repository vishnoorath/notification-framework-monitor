import * as React from "react";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "@/lib/utils";

const badgeVariants = cva(
  "inline-flex items-center rounded-full border px-2.5 py-0.5 text-xs font-semibold transition-colors focus:outline-none focus:ring-2 focus:ring-ring focus:ring-offset-2",
  {
    variants: {
      variant: {
        default: "border-transparent bg-primary text-primary-foreground",
        secondary: "border-transparent bg-secondary text-secondary-foreground",
        destructive: "border-transparent bg-destructive text-destructive-foreground",
        outline: "text-foreground",
        // Status variants mapped to PRD §7.6
        ok: "border-transparent bg-status-ok/15 text-status-ok",
        fail: "border-transparent bg-status-fail/15 text-status-fail",
        warn: "border-transparent bg-status-warn/15 text-status-warn",
        skip: "border-transparent bg-status-skip/15 text-status-skip",
        running: "border-transparent bg-status-running/15 text-status-running",
        pending: "border-transparent bg-status-pending/15 text-status-pending",
      },
    },
    defaultVariants: { variant: "default" },
  },
);

export interface BadgeProps
  extends React.HTMLAttributes<HTMLDivElement>,
    VariantProps<typeof badgeVariants> {}

function Badge({ className, variant, ...props }: BadgeProps) {
  return <div className={cn(badgeVariants({ variant }), className)} {...props} />;
}

export { Badge, badgeVariants };
