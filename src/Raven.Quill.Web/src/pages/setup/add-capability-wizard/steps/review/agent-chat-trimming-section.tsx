import { useState } from "react";
import { ChevronDown, ChevronRight } from "lucide-react";
import { type FieldPath, useFormContext, useWatch } from "react-hook-form";
import { FormCardSwitch } from "@/components/form/form-card-switch";
import { FormDurationPicker } from "@/components/form/form-duration-picker";
import { FormInput } from "@/components/form/form-input";
import { FormTextarea } from "@/components/form/form-textarea";
import { Button } from "@/components/shadcn/ui/button";
import { cn } from "@/lib/utils";
import {
    DEFAULT_MAX_TOKENS_AFTER_SUMMARIZATION,
    DEFAULT_MAX_TOKENS_BEFORE_SUMMARIZATION,
    type AgentFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

const DEFAULT_PROMPT_PLACEHOLDER = "Default prompt";

export function AgentChatTrimmingSection({ className }: { className?: string }) {
    const { control, getFieldState, trigger } = useFormContext<AgentFormData>();
    const [isHistoryEnabled, hasHistoryExpiration] = useWatch({
        control,
        name: ["review.chatTrimming.isHistoryEnabled", "review.chatTrimming.hasHistoryExpiration"],
    });

    // An error that depends on another field is checked again when that field changes, but only while it shows,
    // so a field the user has not reached yet gets its error when the form is saved.
    function revalidateIfInvalid(name: FieldPath<AgentFormData>) {
        if (getFieldState(name).invalid) {
            void trigger(name);
        }
    }

    return (
        <div className={cn("flex flex-col gap-5 rounded-lg border bg-background p-4", className)}>
            <div className="grid gap-4 sm:grid-cols-2">
                <FormInput
                    control={control}
                    name="review.chatTrimming.maxTokensBeforeSummarization"
                    type="number"
                    label="Max tokens before summarization"
                    placeholder={`${DEFAULT_MAX_TOKENS_BEFORE_SUMMARIZATION} (default)`}
                    description="The agent summarizes the conversation when it uses more tokens than this."
                    afterChange={() => revalidateIfInvalid("review.chatTrimming.maxTokensAfterSummarization")}
                />
                <FormInput
                    control={control}
                    name="review.chatTrimming.maxTokensAfterSummarization"
                    type="number"
                    label="Max tokens after summarization"
                    placeholder={`${DEFAULT_MAX_TOKENS_AFTER_SUMMARIZATION} (default)`}
                    description="The maximum number of tokens to retain in the conversation after summarization. Messages exceeding this limit will be removed, starting from the oldest."
                />
            </div>

            <div className="flex flex-col gap-3">
                <FormCardSwitch
                    control={control}
                    name="review.chatTrimming.isHistoryEnabled"
                    title="Enable history"
                    description="Keep the original messages from before each summarization in the @conversations-history collection."
                    afterChange={() => revalidateIfInvalid("review.chatTrimming.historyExpirationInSec")}
                />
                {isHistoryEnabled && (
                    <FormCardSwitch
                        control={control}
                        name="review.chatTrimming.hasHistoryExpiration"
                        title="Set history expiration"
                        description="Delete the kept history after a set time. Without it, the history is kept until you delete it."
                        afterChange={() => revalidateIfInvalid("review.chatTrimming.historyExpirationInSec")}
                    />
                )}
                {isHistoryEnabled && hasHistoryExpiration && (
                    <FormDurationPicker
                        control={control}
                        name="review.chatTrimming.historyExpirationInSec"
                        label="History expiration"
                    />
                )}
            </div>

            <SummarizationPrompts />
        </div>
    );
}

function SummarizationPrompts() {
    const { control } = useFormContext<AgentFormData>();
    const [isExpanded, setIsExpanded] = useState(false);

    return (
        <div className="flex flex-col gap-3">
            <Button
                type="button"
                variant="ghost"
                size="sm"
                className="self-start"
                aria-expanded={isExpanded}
                onClick={() => setIsExpanded((expanded) => !expanded)}
            >
                {isExpanded ? (
                    <ChevronDown className="size-4" aria-hidden="true" />
                ) : (
                    <ChevronRight className="size-4" aria-hidden="true" />
                )}
                Summarization prompts
            </Button>
            {isExpanded && (
                <div className="flex flex-col gap-5">
                    <FormTextarea
                        control={control}
                        name="review.chatTrimming.summarizationTaskBeginningPrompt"
                        label="Summarization beginning prompt"
                        placeholder={DEFAULT_PROMPT_PLACEHOLDER}
                        rows={6}
                        description="The instruction placed before the conversation messages in the summarization request, followed by the agent's system prompt. Use it to set the summary's structure, tone and level of detail. Leave it empty to use the default prompt."
                    />
                    <FormTextarea
                        control={control}
                        name="review.chatTrimming.summarizationTaskEndPrompt"
                        label="Summarization end prompt"
                        placeholder={DEFAULT_PROMPT_PLACEHOLDER}
                        rows={4}
                        description="The prompt placed after the conversation messages that asks the LLM to write the summary. Leave it empty to use the default prompt."
                    />
                    <FormInput
                        control={control}
                        name="review.chatTrimming.summaryPrefix"
                        label="Summary prefix"
                        placeholder="Default prefix"
                        description="The text added to the start of the summary, which replaces the earlier messages in the LLM's context. Leave it empty to use the default prefix."
                    />
                </div>
            )}
        </div>
    );
}
