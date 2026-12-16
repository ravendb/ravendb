import { useQuery } from "@tanstack/react-query";
import { useParams } from "react-router";
import { api } from "@/api/api";
import { AiConsentGate } from "@/components/ai-consent/ai-consent-gate";
import { Button } from "@/components/shadcn/ui/button";
import { Text } from "@/components/typography";
import { AgentPlannerFigure } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-figure";
import { startProposal } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";

export function AgentPlannerStart({ isBusy, onManual }: { isBusy: boolean; onManual: () => void }) {
    const { slug = "" } = useParams();
    const collectionsQuery = useQuery(api.queries.aiAgentPlanner.collections(slug));

    return (
        <div className="flex min-h-80 flex-1 flex-col overflow-hidden rounded-lg border bg-background">
            <AiConsentGate
                variant="hero"
                copy={{
                    title: "Find out who could use an AI agent, and what they'd ask it",
                    description:
                        "The planner proposes agents from the shape of your collections, never the documents in them. You choose which ones to build.",
                    acceptLabel: "Start the AI Agent planner",
                }}
                figure={
                    collectionsQuery.data && collectionsQuery.data.length > 0 ? (
                        <AgentPlannerFigure collections={collectionsQuery.data} />
                    ) : undefined
                }
                onGranted={() => void startProposal()}
                secondaryAction={
                    <Text as="span" variant="muted">
                        or{" "}
                        <Button
                            variant="link"
                            className="h-auto p-0 text-foreground underline decoration-border underline-offset-3"
                            disabled={isBusy}
                            onClick={onManual}
                        >
                            configure an agent manually
                        </Button>
                        .
                    </Text>
                }
            />
        </div>
    );
}
