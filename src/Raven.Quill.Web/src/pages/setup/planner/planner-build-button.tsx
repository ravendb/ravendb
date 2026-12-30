import { Hammer } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { cn } from "@/lib/utils";

export function PlannerBuildButton({
    label,
    blockReason,
    waitTextId,
    onBuild,
    isPrimary = false,
}: {
    label: string;
    blockReason: string;
    /** The id of the text beside the button that says what the build waits for. The button is off while it is set. */
    waitTextId?: string;
    onBuild: () => void;
    isPrimary?: boolean;
}) {
    const isBlocked = Boolean(blockReason || waitTextId);
    const button = (
        <Button
            variant={isPrimary ? "default" : "outline"}
            size="sm"
            aria-disabled={isBlocked ? true : undefined}
            // The tooltip describes the button itself, and even an undefined value here would take that off.
            {...(!blockReason && { "aria-describedby": waitTextId })}
            className={cn(isBlocked && "cursor-not-allowed opacity-50")}
            // The second click of a double click belongs to the button that was here before the page moved.
            onClick={({ detail }) => !isBlocked && detail < 2 && onBuild()}
        >
            <Hammer data-icon="inline-start" />
            {label}
        </Button>
    );

    if (!blockReason) {
        return button;
    }

    return (
        <Tooltip>
            <TooltipTrigger asChild>{button}</TooltipTrigger>
            <TooltipContent>{blockReason}</TooltipContent>
        </Tooltip>
    );
}
