import type { ReactNode } from "react";
import { PanelRightClose, Sparkle } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Heading, Text } from "@/components/typography";

export function PlannerChatPanel({
    title,
    status,
    transcript,
    bottom,
    onHide,
}: {
    title: string;
    status: string;
    transcript: ReactNode;
    bottom: ReactNode;
    onHide: () => void;
}) {
    return (
        <aside aria-label="Chat" className="flex h-full min-h-0 flex-col bg-surface2">
            <div className="flex min-h-13 items-center gap-2.5 border-b py-2 pr-2 pl-3.5">
                <span
                    aria-hidden="true"
                    className="flex size-6 shrink-0 items-center justify-center rounded-full bg-badge-default-bg text-primary-strong"
                >
                    <Sparkle className="size-3.5" />
                </span>
                <div className="flex min-w-0 flex-1 flex-col">
                    <Heading as="h2" variant="label" className="truncate">
                        {title}
                    </Heading>
                    <Text as="span" variant="caption">
                        {status}
                    </Text>
                </div>
                <Tooltip>
                    <TooltipTrigger asChild>
                        <Button
                            variant="ghost"
                            size="icon-sm"
                            className="text-muted-foreground"
                            aria-label="Hide the chat"
                            onClick={onHide}
                        >
                            <PanelRightClose aria-hidden="true" />
                        </Button>
                    </TooltipTrigger>
                    <TooltipContent>Hide the chat</TooltipContent>
                </Tooltip>
            </div>
            {transcript}
            <div className="flex flex-col gap-2 px-3 pb-3">{bottom}</div>
        </aside>
    );
}
