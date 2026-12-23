import { useFormContext } from "react-hook-form";
import { FormTextarea } from "@/components/form/form-textarea";
import type { AgentFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

const SYSTEM_PROMPT_PLACEHOLDER =
    "Describe the agent's purpose and capabilities. " +
    "E.g.: You are a customer support assistant for an e-commerce platform, " +
    "capable of answering questions about products and orders.";

/**
 * A suggested prompt can run long, so the field starts at five and a half lines: the cut line shows there is more.
 * The 1rem and 2px are the textarea's vertical padding and border.
 */
export function AgentSystemPromptField() {
    const { control } = useFormContext<AgentFormData>();

    return (
        <FormTextarea
            control={control}
            name="review.systemPrompt"
            label="System prompt"
            placeholder={SYSTEM_PROMPT_PLACEHOLDER}
            textareaClassName="field-sizing-fixed h-[calc(5.5lh+1rem+2px)] resize-y"
            description="Defines the agent's role and capabilities, guiding the LLM's responses throughout the conversation."
        />
    );
}
