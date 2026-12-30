import type { ReactNode } from "react";
import { Pencil } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { Spinner } from "@/components/shadcn/ui/spinner";
import { Text } from "@/components/typography";
import { formatCount } from "@/lib/format";

export function PlannerUnsavedBar({
    unsavedCount,
    note,
    isSaving,
    isSaveDisabled,
    onDiscard,
    onSave,
    children,
}: {
    unsavedCount: number;
    note: string;
    isSaving: boolean;
    isSaveDisabled: boolean;
    onDiscard: () => void;
    onSave: () => void;
    /** What the last save left to fix in the plan as a whole. */
    children?: ReactNode;
}) {
    return (
        <div role="status" className="flex flex-col gap-3 rounded-lg border border-primary/50 bg-primary/8 px-4 py-3">
            <div className="flex flex-wrap items-center gap-x-4 gap-y-2.5">
                <div className="flex min-w-0 flex-[1_1_15rem] flex-col">
                    <Text as="span" variant="label">
                        You have {formatCount(unsavedCount, "unsaved change")}
                    </Text>
                    <Text as="span" variant="muted">
                        {note}
                    </Text>
                </div>
                <div className="flex gap-2">
                    <Button variant="outline" disabled={isSaving} onClick={onDiscard}>
                        Discard
                    </Button>
                    <Button disabled={isSaving || isSaveDisabled} onClick={onSave}>
                        {isSaving && <Spinner />}
                        Save plan
                    </Button>
                </div>
            </div>
            {children}
        </div>
    );
}

export function PlannerEditsDisabledNote() {
    return (
        <Text variant="caption" className="flex items-center gap-1.5">
            <Pencil className="size-3" aria-hidden="true" />
            Manual edits are off while a conversation is working.
        </Text>
    );
}
