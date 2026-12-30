import { useParams } from "react-router";
import { Alert } from "@/components/shadcn/ui/alert";
import { Heading } from "@/components/typography";
import { formatCount } from "@/lib/format";
import { ChannelsSection } from "@/pages/apps/channels-section";
import { useCapabilityWizardStore } from "@/pages/setup/add-capability-wizard/capability-wizard-store";
import { describeNotSaved } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { PlannerStatusLine } from "@/pages/setup/planner/planner-status-line";

// The wizard's final, optional step. Reached only after the agents are saved; lets the operator
// attach channels to each new agent or finish and do it later.
export function ChannelsStep() {
    const { slug = "" } = useParams();
    const createdAgents = useCapabilityWizardStore((state) => state.createdAgents);
    const applyResults = useCapabilityWizardStore((state) => state.applyResults);
    const notSaved = applyResults.filter((result) => result.status !== "Saved");

    if (createdAgents.length === 0) {
        return <Alert>Create an agent first to add channels.</Alert>;
    }

    return (
        <div className="flex flex-col gap-6">
            {applyResults.length > 0 && (
                <div className="flex flex-col gap-2">
                    <Heading as="h2" variant="section">
                        {notSaved.length > 0
                            ? `${createdAgents.length} of ${formatCount(applyResults.length, "agent")} saved`
                            : `${formatCount(createdAgents.length, "agent")} saved`}
                    </Heading>
                    {notSaved.map((result) => (
                        <PlannerStatusLine
                            key={result.agent}
                            tone={result.status === "Failed" ? "problem" : "idle"}
                            title={`Not saved: ${result.agent}`}
                            text={describeNotSaved(result)}
                        />
                    ))}
                </div>
            )}
            {createdAgents.map((agent) => (
                <ChannelsSection key={agent.agentId} slug={slug} agent={agent} nested />
            ))}
        </div>
    );
}
