import type { ReactNode } from "react";
import { CircleAlert, CircleCheck, CircleDashed, CircleHelp, CirclePause } from "lucide-react";
import { Spinner } from "@/components/shadcn/ui/spinner";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

export type PlannerStatusTone = "working" | "ask" | "problem" | "next" | "idle" | "done";

const TONE_ICONS: Record<PlannerStatusTone, ReactNode> = {
    working: <Spinner className="text-primary-strong" />,
    ask: <CircleHelp className="size-4 text-primary-strong" />,
    problem: <CircleAlert className="size-4 text-badge-destructive-fg" />,
    next: <CircleDashed className="size-4 text-muted-foreground" />,
    idle: <CirclePause className="size-4 text-muted-foreground" />,
    done: <CircleCheck className="size-4 text-badge-success-fg" />,
};

export function PlannerStatusLine({
    tone,
    title,
    text,
    action,
}: {
    tone: PlannerStatusTone;
    title: string;
    text: string;
    action?: ReactNode;
}) {
    return (
        <div
            role="status"
            className={cn(
                "flex flex-wrap items-center gap-x-3 gap-y-2 rounded-lg bg-foreground/5 py-2.5 pr-2.5 pl-3",
                tone === "problem" && "bg-badge-destructive-bg",
                tone === "done" && "bg-badge-success-bg",
            )}
        >
            <span className="flex size-5 shrink-0 items-center justify-center" aria-hidden="true">
                {TONE_ICONS[tone]}
            </span>
            <div className="flex min-w-0 flex-[1_1_15rem] flex-col">
                <Text as="span" variant="label">
                    {title}
                </Text>
                <Text as="span" variant="muted">
                    {text}
                </Text>
            </div>
            {action && <div className="flex flex-wrap gap-2">{action}</div>}
        </div>
    );
}
