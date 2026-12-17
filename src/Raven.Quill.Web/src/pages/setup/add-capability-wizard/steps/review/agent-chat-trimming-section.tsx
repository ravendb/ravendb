import { useState } from "react";
import { ChevronDown, ChevronRight } from "lucide-react";
import { useFormContext, useWatch } from "react-hook-form";
import { FormCardSwitch } from "@/components/form/form-card-switch";
import { FormDurationInput } from "@/components/form/form-duration-input";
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
    const { control } = useFormContext<AgentFormData>();
    const [isHistoryEnabled, hasHistoryExpiration] = useWatch({
        control,
        name: ["review.chatTrimming.isHistoryEnabled", "review.chatTrimming.hasHistoryExpiration"],
    });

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
                />
                <FormInput
                    control={control}
                    name="review.chatTrimming.maxTokensAfterSummarization"
                    type="number"
                    label="Max tokens after summarization"
                    placeholder={`${DEFAULT_MAX_TOKENS_AFTER_SUMMARIZATION} (default)`}
                    description="The most tokens the conversation keeps after summarization. The oldest messages above this limit are removed."
                />
            </div>

            <div className="flex flex-col gap-3">
                <FormCardSwitch
                    control={control}
                    name="review.chatTrimming.isHistoryEnabled"
                    title="Enable history"
                    description="Keep the original messages from before each summarization in the @conversations-history collection."
                />
                {isHistoryEnabled && (
                    <FormCardSwitch
                        control={control}
                        name="review.chatTrimming.hasHistoryExpiration"
                        title="Set history expiration"
                        description="Delete the kept history after a set time. Without it, the history is kept until you delete it."
                    />
                )}
                {isHistoryEnabled && hasHistoryExpiration && (
                    <FormDurationInput
                        control={control}
                        name="review.chatTrimming.historyExpirationInSec"
                        label="History expiration"
                        defaultUnit="days"
                        placeholder="e.g. 30"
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
