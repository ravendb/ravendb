import type { ReactNode } from "react";
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from "@/components/shadcn/ui/resizable";
import { TooltipProvider } from "@/components/shadcn/ui/tooltip";

export function PlannerWorkspaceLayout({
    isChatOpen,
    main,
    chat,
}: {
    isChatOpen: boolean;
    main: ReactNode;
    chat: ReactNode;
}) {
    return (
        <TooltipProvider>
            <div className="flex min-h-80 flex-1 overflow-hidden rounded-lg border bg-background">
                {isChatOpen ? (
                    <ResizablePanelGroup orientation="horizontal">
                        <ResizablePanel minSize="22rem" className="min-w-0">
                            {main}
                        </ResizablePanel>
                        <ResizableHandle withHandle />
                        <ResizablePanel defaultSize="26rem" minSize="20rem" maxSize="45rem" className="min-w-0">
                            {chat}
                        </ResizablePanel>
                    </ResizablePanelGroup>
                ) : (
                    main
                )}
            </div>
        </TooltipProvider>
    );
}
