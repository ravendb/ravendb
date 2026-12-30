import { useState, type ReactNode } from "react";
import { ChevronDown, ChevronUp, Trash2 } from "lucide-react";
import { useFormContext, useFormState, type FieldPath } from "react-hook-form";
import { FormErrorIcon } from "@/components/form/form-error-icon";
import { Button } from "@/components/shadcn/ui/button";
import { Separator } from "@/components/shadcn/ui/separator";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";
import type { AgentFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

type ConfigItemCardProps = {
    isInitiallyExpanded: boolean;
    // The item in the form, e.g. "review.queries.0".
    path: FieldPath<AgentFormData>;
    // Title of the expanded editor, e.g. "Configure parameter".
    editTitle: string;
    // Collapsed one-line summary of the item.
    summary: ReactNode;
    badges?: ReactNode;
    onRemove: () => void;
    children: ReactNode;
};

/**
 * Collapsed/expanded shell shared by the parameter, query-tool and action list items in the agent configuration
 * editor (same interaction as Studio's EditAiAgent items). Expanding stays out of the form: a setValue inside a
 * field array gives every item a new key, so the list would mount again and the page would lose its scroll position.
 * A card opens when its item gets an error, or has one when the form is submitted, so the error is not hidden.
 */
export function ConfigItemCard({
    isInitiallyExpanded,
    path,
    editTitle,
    summary,
    badges,
    onRemove,
    children,
}: ConfigItemCardProps) {
    const { control } = useFormContext<AgentFormData>();
    const { submitCount } = useFormState({ control });
    const [isExpanded, setIsExpanded] = useState(isInitiallyExpanded);

    return (
        <div className={cn("flex flex-col rounded-md border bg-background", isExpanded ? "gap-3 p-3" : "px-3 py-2")}>
            <div className="flex items-center justify-between gap-3">
                {isExpanded ? (
                    <Text as="span" variant="label">
                        {editTitle}
                    </Text>
                ) : (
                    <div className="min-w-0 flex-1">{summary}</div>
                )}
                {badges && <div className="ml-auto flex max-w-1/2 min-w-0 empty:hidden">{badges}</div>}
                <div className="flex shrink-0 items-center gap-1.5">
                    <FormErrorIcon
                        key={submitCount}
                        control={control}
                        paths={[path]}
                        onError={() => setIsExpanded(true)}
                    />
                    <Button variant="ghost" size="icon-sm" aria-label="Remove" onClick={onRemove}>
                        <Trash2 className="text-destructive" />
                    </Button>
                    <Button
                        variant="ghost"
                        size="icon-sm"
                        aria-label={isExpanded ? "Collapse" : "Edit"}
                        aria-expanded={isExpanded}
                        onClick={() => setIsExpanded(!isExpanded)}
                    >
                        {isExpanded ? <ChevronUp /> : <ChevronDown />}
                    </Button>
                </div>
            </div>
            {isExpanded && (
                <>
                    <Separator />
                    {children}
                </>
            )}
        </div>
    );
}

export function ConfigListEmpty({ label }: { label: string }) {
    return (
        <Text
            variant="caption"
            as="div"
            className="flex items-center justify-center rounded-md border border-dashed py-6"
        >
            {label}
        </Text>
    );
}
