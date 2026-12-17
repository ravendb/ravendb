import type { ReactNode } from "react";
import { useFormContext, useWatch } from "react-hook-form";
import { InputGroupAddon } from "@/components/shadcn/ui/input-group";
import { FormInput } from "@/components/form/form-input";
import { GenerateFromNameButton } from "@/components/form/generate-from-name-button";
import { FormTextarea } from "@/components/form/form-textarea";
import {
    toAgentIdentifier,
    type AgentFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import { AgentActionsSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-actions-section";
import { AgentChatTrimmingSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-chat-trimming-section";
import { AgentMaxModelIterationsField } from "@/pages/setup/add-capability-wizard/steps/review/agent-max-model-iterations-field";
import { AgentParametersSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-parameters-section";
import { AgentQueryToolsSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-query-tools-section";
import { SectionHeader } from "@/components/section-header";

export const SYSTEM_PROMPT_PLACEHOLDER =
    "Describe the agent's purpose and capabilities. " +
    "E.g.: You are a customer support assistant for an e-commerce platform, " +
    "capable of answering questions about products and orders.";

export function AgentConfigurationTab() {
    const { control, getValues, setValue } = useFormContext<AgentFormData>();
    const [name, identifier] = useWatch({ control, name: ["review.name", "review.identifier"] });
    const hasEditedIdentifier = useCapabilityWizardStore((state) => state.hasEditedIdentifier);
    const setHasEditedIdentifier = useCapabilityWizardStore((state) => state.setHasEditedIdentifier);

    function setIdentifierFromName(name: string) {
        setValue("review.identifier", toAgentIdentifier(name), { shouldValidate: true });
    }

    return (
        <div className="flex flex-col gap-4">
            <div className="flex flex-col gap-8">
                <ConfigurationSection
                    title="Configure basic settings"
                    description="Define your agent's purpose and its AI provider connection."
                >
                    <div className="flex flex-col gap-5 rounded-lg border bg-background p-4">
                        <FormInput
                            control={control}
                            name="review.name"
                            label="Agent name"
                            placeholder="e.g. Customer Service Agent"
                            afterChange={(event) => {
                                if (!hasEditedIdentifier) {
                                    setIdentifierFromName(event.target.value);
                                }
                            }}
                        />
                        <FormInput
                            control={control}
                            name="review.identifier"
                            label="Identifier"
                            placeholder="e.g. customer-service-agent"
                            description="A unique identifier for the agent. Permanent once the agent is created."
                            // The identifier follows the agent name until the operator types their own.
                            afterChange={(event) =>
                                setHasEditedIdentifier(
                                    event.target.value !== toAgentIdentifier(getValues("review.name")),
                                )
                            }
                            addons={
                                <InputGroupAddon align="inline-end">
                                    <GenerateFromNameButton
                                        isAlreadyGenerated={identifier === toAgentIdentifier(name)}
                                        alreadyGeneratedTooltip="The identifier is already generated from the agent name."
                                        onGenerate={() => {
                                            setIdentifierFromName(name);
                                            setHasEditedIdentifier(false);
                                        }}
                                    />
                                </InputGroupAddon>
                            }
                        />
                        <AgentMaxModelIterationsField />
                        <FormTextarea
                            control={control}
                            name="review.systemPrompt"
                            label="System prompt"
                            placeholder={SYSTEM_PROMPT_PLACEHOLDER}
                            rows={7}
                            description="Defines the agent's role and capabilities, guiding the LLM's responses throughout the conversation."
                        />
                    </div>
                </ConfigurationSection>

                <ConfigurationSection
                    title="Set agent parameters"
                    description="Define query parameters that the agent will replace with fixed values before executing a query tool against the database."
                >
                    <AgentParametersSection />
                </ConfigurationSection>

                <ConfigurationSection
                    title="Define agent tools"
                    description="Tools are a controlled way to pass context to the LLM."
                >
                    <AgentQueryToolsSection />
                </ConfigurationSection>

                <ConfigurationSection
                    title="Define agent actions"
                    description="Actions let the agent call an external webhook during a conversation and use its response."
                >
                    <AgentActionsSection />
                </ConfigurationSection>

                <ConfigurationSection
                    title="Configure chat trimming"
                    description="Summarize older messages when a conversation gets long."
                >
                    <AgentChatTrimmingSection />
                </ConfigurationSection>
            </div>
        </div>
    );
}

function ConfigurationSection({
    title,
    description,
    children,
}: {
    title: string;
    description: string;
    children: ReactNode;
}) {
    return (
        <section className="flex flex-col gap-3">
            <SectionHeader level="section" title={title} description={description} />
            {children}
        </section>
    );
}
