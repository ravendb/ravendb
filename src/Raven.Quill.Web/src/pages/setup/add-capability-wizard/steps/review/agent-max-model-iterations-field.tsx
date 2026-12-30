import { useFormContext } from "react-hook-form";
import { FormInput } from "@/components/form/form-input";
import {
    DEFAULT_MAX_MODEL_ITERATIONS_PER_CALL,
    type AgentFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

export function AgentMaxModelIterationsField() {
    const { control } = useFormContext<AgentFormData>();

    return (
        <FormInput
            control={control}
            name="review.maxModelIterationsPerCall"
            type="number"
            label="Max model iterations per prompt"
            placeholder={`${DEFAULT_MAX_MODEL_ITERATIONS_PER_CALL} (default)`}
            description="How many times the LLM can request tools (queries or actions) for one prompt before it must reply. Set it to 0 to stop the LLM from requesting tools. Queries that add to the initial context still run."
        />
    );
}
