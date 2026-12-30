import type { WizardBadgeContext, WizardSteps } from "@/components/form/wizard/form-wizard";
import { Badge } from "@/components/shadcn/ui/badge";
import { formatCount } from "@/lib/format";
import { getOptionLabel } from "@/lib/form-utils";
import { useCapabilityWizardStore, type AgentMode } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import type { AgentFormData, AgentStepId } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { CAPABILITY_OPTIONS } from "@/pages/setup/add-capability-wizard/steps/capability/capability-options";
import { ChooseCapabilityStep } from "@/pages/setup/add-capability-wizard/steps/capability/choose-capability-step";
import { ChannelsStep } from "@/pages/setup/add-capability-wizard/steps/channels/channels-step";
import { ConnectProviderStep } from "@/pages/setup/add-capability-wizard/steps/connect/connect-provider-step";
import { PlanHeaderActions, PlanStep } from "@/pages/setup/add-capability-wizard/steps/plan/plan-step";
import { usePlanStep } from "@/pages/setup/add-capability-wizard/steps/plan/use-plan-step";
import { ReviewAgentStep } from "@/pages/setup/add-capability-wizard/steps/review/review-agent-step";
import { ReviewTestAgentButton } from "@/pages/setup/add-capability-wizard/steps/review/test-agent-sheet";
import { useBackToPlanner } from "@/pages/setup/add-capability-wizard/steps/review/use-back-to-planner";
import { useProvisionAgentStep } from "@/pages/setup/add-capability-wizard/steps/review/use-provision-agent-step";

const CAPABILITY_FLOWS: Record<AgentMode, AgentStepId[]> = {
    planner: ["capability", "connection", "plan", "channels"],
    manual: ["capability", "connection", "review", "channels"],
};

export function getCapabilityFlow(mode: AgentMode): AgentStepId[] {
    return CAPABILITY_FLOWS[mode];
}

export const useCapabilitySteps = (): WizardSteps<AgentStepId, AgentFormData> => {
    const provisionAgentBeforeNext = useProvisionAgentStep();
    const planStep = usePlanStep();
    const backToPlanner = useBackToPlanner();
    const createdCount = useCapabilityWizardStore((state) => state.createdAgents.length);

    return {
        capability: {
            title: "Choose an AI Capability",
            bodyComponent: ChooseCapabilityStep,
            validate: "capability",
            badgeFields: ["capability.type"],
            badge: ({ isComplete, values }: WizardBadgeContext<AgentFormData>) => {
                if (!isComplete) {
                    return null;
                }
                return <Badge variant="primary">{getOptionLabel(CAPABILITY_OPTIONS, values.capability.type)}</Badge>;
            },
        },
        connection: {
            title: "Connect your agent to AI Provider",
            description: "Choose the AI provider connection string your agent will use.",
            bodyComponent: ConnectProviderStep,
            validate: "connection",
            // Only the AI Agent capability exists today, so there's nothing else to pick on the
            // previous step; hide Back so users can't land on it and get stuck.
            canGoBack: false,
            badge: ({ isComplete }: WizardBadgeContext<AgentFormData>) => {
                if (!isComplete) {
                    return null;
                }
                return <Badge variant="success">Successfully connected</Badge>;
            },
        },
        plan: {
            title: "Plan your AI agents",
            bodyComponent: PlanStep,
            headerAction: PlanHeaderActions,
            isFullHeight: true,
            // The agents live in the planner's plan, not in form fields. Saving them is what finishing the step does.
            validate: false,
            beforeNext: planStep.beforeNext,
            confirmNext: planStep.confirmNext,
            isNextDisabled: planStep.isNextDisabled,
            nextNote: planStep.nextNote,
            nextLabel: planStep.nextLabel,
            back: planStep.back,
            badge: ({ isComplete }: WizardBadgeContext<AgentFormData>) =>
                isComplete && createdCount > 0 ? (
                    <Badge variant="success">{formatCount(createdCount, "agent")} saved</Badge>
                ) : null,
        },
        review: {
            title: "Configure your agent",
            bodyComponent: ReviewAgentStep,
            validate: "review",
            back: backToPlanner,
            // Provisions the agent on the way out, then the wizard advances to the optional
            // channels step.
            beforeNext: provisionAgentBeforeNext,
            nextLabel: "Save agent",
            footerComponent: ReviewTestAgentButton,
            badge: ({ isComplete }: WizardBadgeContext<AgentFormData>) => {
                if (!isComplete) {
                    return null;
                }
                return <Badge variant="success">Agent created</Badge>;
            },
        },
        channels: {
            title: "Add a channel",
            description:
                "Your agents are ready. This step is optional: connect a channel so people can reach them, or skip for now and add channels later.",
            bodyComponent: ChannelsStep,
            // Channels are created through their own API, not via the wizard form.
            validate: false,
            // The agents were already saved on the previous step. Do not offer navigation that
            // could save them a second time or imply that cancelling would undo it.
            canCancel: false,
            canGoBack: false,
        },
    };
};
