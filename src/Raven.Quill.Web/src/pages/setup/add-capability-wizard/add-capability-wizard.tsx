import { useEffect } from "react";
import { zodResolver } from "@hookform/resolvers/zod";
import { FormProvider, useForm } from "react-hook-form";
import { useNavigate, useParams, useSearchParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import { api } from "@/api/api";
import { appRoutes } from "@/lib/app-routes";
import { useUnsavedChanges } from "@/components/form/unsaved-changes/use-unsaved-changes";
import { FormWizard } from "@/components/form/wizard/form-wizard";
import {
    createAgentSchema,
    type AgentFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import { emptyAgentConfiguration } from "@/pages/setup/add-capability-wizard/agent-config-form";
import { getCapabilityFlow, useCapabilitySteps } from "@/pages/setup/add-capability-wizard/capability-wizard-flow";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import { useExistingAgents } from "@/pages/setup/add-capability-wizard/use-existing-agents";
import { preventEnterKeySubmission } from "@/lib/form-utils";
import {
    selectHasPageOnlyWork,
    selectHasUnsavedEdits,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";

export function AddCapabilityWizard() {
    const resetStore = useCapabilityWizardStore((state) => state.reset);
    const resetAgentPlanner = useAgentPlannerStore((state) => state.reset);
    const existingAgents = useExistingAgents();

    const form = useForm<AgentFormData>({
        mode: "onChange",
        resolver: zodResolver(createAgentSchema(existingAgents)),
        defaultValues: getDefaultValues(),
    });

    useEffect(() => {
        resetStore();
        resetAgentPlanner();

        return () => {
            resetStore();
            resetAgentPlanner();
        };
    }, [resetStore, resetAgentPlanner]);

    return (
        <FormProvider {...form}>
            {/* The agent is provisioned in the review step's beforeNext (so the wizard can advance
                to the optional channels step), not on form submit. The form element just provides
                the RHF context and swallows stray Enter-key submits. */}
            <form onSubmit={(event) => event.preventDefault()} onKeyDown={preventEnterKeySubmission} className="h-full">
                <AddCapabilityWizardBody />
            </form>
        </FormProvider>
    );
}

function AddCapabilityWizardBody() {
    const { slug = "" } = useParams();
    const [searchParams] = useSearchParams();
    const navigate = useNavigate();
    const steps = useCapabilitySteps();
    const agentMode = useCapabilityWizardStore((state) => state.agentMode);
    const createdAgents = useCapabilityWizardStore((state) => state.createdAgents);
    const hasUnsavedPlanEdits = useAgentPlannerStore(selectHasUnsavedEdits);
    const hasPageOnlyPlannerWork = useAgentPlannerStore(selectHasPageOnlyWork);

    // Once Save agents ran, the chats and webhooks of this visit are no longer needed.
    useUnsavedChanges(hasUnsavedPlanEdits || (hasPageOnlyPlannerWork && createdAgents.length === 0));

    // The channels step is optional, so the completion button reads "Skip for now" until the
    // operator actually connects a channel. Shares the channels-step query via React Query cache.
    const channelsQuery = useQuery({
        ...api.queries.channels.list(slug),
        enabled: createdAgents.length > 0,
    });
    const hasChannels = (channelsQuery.data ?? []).some((channel) =>
        createdAgents.some((agent) => agent.agentId === channel.agentId),
    );

    // "Add agent" links here with ?capability=agent; the capability step is then already
    // answered (the form defaults to "agent"), so the wizard starts at the connection step.
    const isAgentPreselected = searchParams.get("capability") === "agent";

    return (
        <FormWizard
            steps={steps}
            flow={getCapabilityFlow(agentMode)}
            initialStep={isAgentPreselected ? "connection" : undefined}
            cancel={() => navigate(appRoutes.app(slug))}
            // The agents are saved mid-flow, so from then on the draft is already persisted.
            isSaved={createdAgents.length > 0}
            completion={{
                type: "action",
                label: hasChannels ? "Finish" : "Skip for now",
                onComplete: () => navigate(appRoutes.app(slug)),
            }}
        />
    );
}

function getDefaultValues(): AgentFormData {
    return {
        capability: { type: "agent" },
        connection: { connectionStringName: "" },
        review: emptyAgentConfiguration(),
    };
}
