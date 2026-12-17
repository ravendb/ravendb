import { useEffect, useState } from "react";
import { zodResolver } from "@hookform/resolvers/zod";
import { FormProvider, useForm, useWatch, type FieldPath } from "react-hook-form";
import { z } from "zod";
import type { AiAgentPlanIssue } from "@/api/generated/server-api";
import { CollapsibleSection } from "@/components/collapsible-section";
import { FormErrorIcon } from "@/components/form/form-error-icon";
import { FormTextarea } from "@/components/form/form-textarea";
import {
    buildActionBindings,
    suggestionToAgentConfiguration,
} from "@/pages/setup/add-capability-wizard/agent-config-form";
import {
    editAgentConfigurationSchema,
    type AgentConfigurationFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { ToolScopeBadge } from "@/pages/setup/add-capability-wizard/steps/plan/plan-cards";
import { isToolScoped } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { toPlanConfig } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { AgentActionsSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-actions-section";
import { AgentChatTrimmingSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-chat-trimming-section";
import { AgentMaxModelIterationsField } from "@/pages/setup/add-capability-wizard/steps/review/agent-max-model-iterations-field";
import { SYSTEM_PROMPT_PLACEHOLDER } from "@/pages/setup/add-capability-wizard/steps/review/agent-configuration-tab";
import { AgentParametersSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-parameters-section";
import { AgentQueryToolsSection } from "@/pages/setup/add-capability-wizard/steps/review/agent-query-tools-section";
import { PlannerProblems } from "@/pages/setup/planner/planner-problems";

const agentPlanFormSchema = z.object({ review: editAgentConfigurationSchema });

type AgentPlanFormData = z.infer<typeof agentPlanFormSchema>;

type SectionId = "basic" | "parameters" | "tools" | "actions" | "trimming";

const SECTION_FIELDS: Record<SectionId, readonly FieldPath<AgentPlanFormData>[]> = {
    basic: ["review.maxModelIterationsPerCall", "review.systemPrompt"],
    parameters: ["review.parameters"],
    tools: ["review.queries"],
    actions: ["review.actions"],
    trimming: ["review.chatTrimming"],
};

const ALL_SECTIONS_OPEN: Record<SectionId, boolean> = {
    basic: true,
    parameters: true,
    tools: true,
    actions: true,
    trimming: true,
};

/** The form fields the server's save issues can point at, from the path of the agent's config. */
const ISSUE_FIELDS = new Set([
    "name",
    "systemPrompt",
    "description",
    "query",
    "parametersSampleObject",
    "parametersSchema",
]);

/**
 * Starts from the staged edit or the plan, so it must be mounted again when the plan's version of the agent
 * changes or the edits are discarded. Every change is staged, so the plan's Save plan sends it.
 */
export function AgentPlanForm({ entry, isDisabled }: { entry: AgentPlanEntry; isDisabled: boolean }) {
    const stageEdit = useAgentPlannerStore((state) => state.stageEdit);
    const issues = useAgentPlannerStore((state) => state.saveIssues[entry.name]);
    const validationRequestCount = useAgentPlannerStore((state) => state.validationRequestCount);
    const [built] = useState(() =>
        suggestionToAgentConfiguration(entry.config, useAgentPlannerStore.getState().actionBindings[entry.name] ?? {}),
    );
    const [openSections, setOpenSections] = useState(ALL_SECTIONS_OPEN);
    const form = useForm<AgentPlanFormData>({
        mode: "onChange",
        resolver: zodResolver(agentPlanFormSchema),
        defaultValues: { review: useAgentPlannerStore.getState().edits[entry.name] ?? built },
    });
    const { name, config } = entry;

    useEffect(
        () =>
            form.subscribe({
                formState: { values: true },
                callback: ({ values }) =>
                    stageEdit(name, isSameAgent(config, values.review, built) ? null : values.review),
            }),
        [form, name, config, built, stageEdit],
    );

    useEffect(() => {
        void form.trigger().then(() => {
            for (const issue of issues ?? []) {
                const path = toFormPath(issue);

                if (path) {
                    form.setError(path as FieldPath<AgentPlanFormData>, { type: "server", message: issue.message });
                }
            }
        });
    }, [form, issues, validationRequestCount]);

    const setSectionOpen = (section: SectionId) => (isOpen: boolean) =>
        setOpenSections((sections) => ({ ...sections, [section]: isOpen }));
    const unplacedIssues = (issues ?? []).filter((issue) => !toFormPath(issue)).map((issue) => issue.message);

    return (
        <FormProvider {...form}>
            <fieldset disabled={isDisabled} className="flex min-w-0 flex-col gap-8">
                <PlannerProblems problems={unplacedIssues} />
                <CollapsibleSection
                    title="Basic settings"
                    description="The agent's purpose."
                    errorIcon={<FormErrorIcon control={form.control} paths={SECTION_FIELDS.basic} />}
                    isOpen={openSections.basic}
                    onOpenChange={setSectionOpen("basic")}
                >
                    <div className="flex flex-col gap-5 rounded-lg border bg-card p-4">
                        <AgentMaxModelIterationsField />
                        <FormTextarea
                            control={form.control}
                            name="review.systemPrompt"
                            label="System prompt"
                            placeholder={SYSTEM_PROMPT_PLACEHOLDER}
                            rows={7}
                            description="Defines the agent's role and capabilities, guiding the LLM's responses throughout the conversation."
                        />
                    </div>
                </CollapsibleSection>
                <CollapsibleSection
                    title="Agent parameters"
                    description="Query parameters that the agent will replace with fixed values before executing a query tool against the database."
                    errorIcon={<FormErrorIcon control={form.control} paths={SECTION_FIELDS.parameters} />}
                    isOpen={openSections.parameters}
                    onOpenChange={setSectionOpen("parameters")}
                >
                    <AgentParametersSection className="bg-card" />
                </CollapsibleSection>
                <CollapsibleSection
                    title="Agent tools"
                    description="Tools are a controlled way to pass context to the LLM."
                    errorIcon={<FormErrorIcon control={form.control} paths={SECTION_FIELDS.tools} />}
                    isOpen={openSections.tools}
                    onOpenChange={setSectionOpen("tools")}
                >
                    <ToolsSection />
                </CollapsibleSection>
                <CollapsibleSection
                    title="Agent actions"
                    description="Actions let the agent call an external webhook during a conversation and use its response."
                    errorIcon={<FormErrorIcon control={form.control} paths={SECTION_FIELDS.actions} />}
                    isOpen={openSections.actions}
                    onOpenChange={setSectionOpen("actions")}
                >
                    <AgentActionsSection className="bg-card" />
                </CollapsibleSection>
                <CollapsibleSection
                    title="Chat trimming"
                    description="Summarize older messages when a conversation gets long."
                    errorIcon={<FormErrorIcon control={form.control} paths={SECTION_FIELDS.trimming} />}
                    isOpen={openSections.trimming}
                    onOpenChange={setSectionOpen("trimming")}
                >
                    <AgentChatTrimmingSection className="bg-card" />
                </CollapsibleSection>
            </fieldset>
        </FormProvider>
    );
}

function ToolsSection() {
    const parameters = useWatch<AgentPlanFormData, "review.parameters">({ name: "review.parameters" });
    const scopeParameters = parameters
        .filter((parameter) => !parameter.isSendToModel && parameter.name.trim())
        .map((parameter) => parameter.name.trim());

    return (
        <AgentQueryToolsSection
            className="bg-card"
            renderToolBadges={(tool) => <ToolScopeBadge isScoped={isToolScoped(scopeParameters, tool.query)} />}
        />
    );
}

function isSameAgent(
    config: AgentPlanEntry["config"],
    review: AgentConfigurationFormData,
    built: AgentConfigurationFormData,
): boolean {
    const toComparable = (values: AgentConfigurationFormData) =>
        JSON.stringify([toPlanConfig(config, values), buildActionBindings({ review: values })]);

    return toComparable(review) === toComparable(built);
}

/** "changes[0].config.queries[1].query" points at "review.queries.1.query". */
function toFormPath(issue: AiAgentPlanIssue): string | null {
    const configPath = /^changes\[\d+\]\.config\.(.+)$/i.exec(issue.path ?? "")?.[1];

    // The agent's name has no field here (the header shows it), so its issue stays in the problems list
    if (!configPath || configPath.toLowerCase() === "name") {
        return null;
    }

    const segments = configPath
        .replace(/\[(\d+)\]/g, ".$1")
        .split(".")
        .map((segment) => segment.charAt(0).toLowerCase() + segment.slice(1));
    const field = segments.at(-1) ?? "";

    return ISSUE_FIELDS.has(field) ? `review.${segments.join(".")}` : null;
}
