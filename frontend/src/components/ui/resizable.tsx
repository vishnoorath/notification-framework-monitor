import { GripVertical } from "lucide-react";
import { Group, Panel, Separator, type GroupProps, type PanelProps, type SeparatorProps } from "react-resizable-panels";
import { cn } from "@/lib/utils";

// Thin shadcn-style wrappers over react-resizable-panels v4.
// v4 renamed: PanelGroup → Group, PanelResizeHandle → Separator. Sizes accept "25%", "320px", etc.

const ResizablePanelGroup = ({ className, ...props }: GroupProps) => (
  <Group
    className={cn("flex h-full w-full data-[orientation=vertical]:flex-col", className)}
    {...props}
  />
);

const ResizablePanel = (props: PanelProps) => <Panel {...props} />;

const ResizableHandle = ({
  withHandle,
  className,
  ...props
}: SeparatorProps & { withHandle?: boolean }) => (
  <Separator
    className={cn(
      "relative flex w-px items-center justify-center bg-border transition-colors",
      "after:absolute after:inset-y-0 after:left-1/2 after:w-1 after:-translate-x-1/2",
      // Hover/drag styling — v4 exposes data-separator attribute hooks
      "hover:bg-ring data-[separator-state=hover]:bg-ring data-[separator-state=drag]:bg-ring",
      "focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring",
      className,
    )}
    {...props}
  >
    {withHandle && (
      <div className="z-10 flex h-6 w-3 items-center justify-center rounded-sm border bg-border opacity-70 transition-opacity hover:opacity-100">
        <GripVertical className="h-2.5 w-2.5" />
      </div>
    )}
  </Separator>
);

export { ResizablePanelGroup, ResizablePanel, ResizableHandle };
