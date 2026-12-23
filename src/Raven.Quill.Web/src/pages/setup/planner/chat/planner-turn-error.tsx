import { CircleX } from "lucide-react";
import { ErrorDetails } from "@/components/data/error-details";
import { Alert, AlertDescription } from "@/components/shadcn/ui/alert";
import { cn } from "@/lib/utils";

const MAX_INLINE_ERROR_LENGTH = 200;

/** An agent's error can carry a whole server stack trace, so its first line shows and the rest folds away. */
export function PlannerTurnError({ error }: { error: string }) {
    const message = error.trim();
    const summary = message.split("\n", 1)[0];
    const hasDetails = summary !== message || summary.length > MAX_INLINE_ERROR_LENGTH;

    return (
        <Alert variant="destructive">
            <CircleX aria-hidden="true" />
            <AlertDescription className="grid gap-2">
                <span className={cn("wrap-anywhere", hasDetails && "line-clamp-3")}>{summary}</span>
                {hasDetails && <ErrorDetails details={message} />}
            </AlertDescription>
        </Alert>
    );
}
