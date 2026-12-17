import { useId } from "react";
import { ArrowRight, CircleX, PenLine } from "lucide-react";
import type { ProposedScenario } from "@/api/generated/server-api";
import { Badge } from "@/components/shadcn/ui/badge";
import { Button } from "@/components/shadcn/ui/button";
import { Skeleton } from "@/components/shadcn/ui/skeleton";
import { Spinner } from "@/components/shadcn/ui/spinner";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Heading, Text } from "@/components/typography";
import { formatCount } from "@/lib/format";
import { cn } from "@/lib/utils";
import { useCanEditAgent } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { PlannedAgentTestButton } from "@/pages/setup/add-capability-wizard/steps/plan/planned-agent-test-button";
import { ScenarioFacts } from "@/pages/setup/add-capability-wizard/steps/plan/scenario-facts";
import {
    countTools,
    isAgentBuilt,
    selectApplyFailure,
    selectIsBuilding,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { useAgentPlannerStore } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

export function AgentCard({ entry }: { entry: AgentPlanEntry }) {
    const showView = useAgentPlannerStore((state) => state.showView);
    const toggleRemoval = useAgentPlannerStore((state) => state.toggleRemoval);
    const isRemoved = useAgentPlannerStore((state) => state.removals.includes(entry.name));
    const applyFailure = useAgentPlannerStore((state) => selectApplyFailure(state, entry.name));
    const canEdit = useCanEditAgent(entry.name);
    const titleId = useId();

    return (
        <article
            aria-labelledby={titleId}
            className={cn(
                "flex flex-col gap-1.5 rounded-lg border bg-card px-4 py-3.5",
                isRemoved && "border-dashed bg-transparent",
            )}
        >
            <div className="mb-0.5 flex items-start gap-3">
                <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1">
                    <Heading as="h4" variant="subsection" id={titleId} className="min-w-0">
                        {entry.name}
                    </Heading>
                    <AgentBadges entry={entry} />
                </div>
                <div className="flex shrink-0 flex-wrap justify-end gap-2">
                    <PlannedAgentTestButton entry={entry} size="sm" aria-describedby={titleId} />
                    <Button
                        variant="outline"
                        size="sm"
                        aria-describedby={titleId}
                        disabled={!canEdit}
                        onClick={() => toggleRemoval(entry.name)}
                    >
                        {isRemoved ? "Keep in the plan" : "Remove"}
                    </Button>
                    <Button
                        variant="outline"
                        size="sm"
                        aria-describedby={titleId}
                        onClick={() => showView({ type: "agent", name: entry.name })}
                    >
                        Open
                        <ArrowRight data-icon="inline-end" />
                    </Button>
                </div>
            </div>
            {entry.scenario && <ScenarioFacts scenario={entry.scenario} />}
            <Text className="text-text-soft">
                {isRemoved ? "Save plan removes this agent." : formatCount(countTools(entry.config), "query tool")}
            </Text>
            {applyFailure && !isRemoved && (
                <Text className="flex items-start gap-2 wrap-anywhere text-badge-destructive-fg">
                    <CircleX className="mt-0.75 size-3.5 shrink-0" aria-hidden="true" />
                    Not saved: {applyFailure.reason}
                </Text>
            )}
        </article>
    );
}

export function AgentBadges({ entry }: { entry: AgentPlanEntry }) {
    const isBuilding = useAgentPlannerStore((state) => selectIsBuilding(state, entry.name));
    const isBuilt = isAgentBuilt(entry);

    return (
        <>
            {isBuilding && (
                <Badge variant="info">
                    <Spinner data-icon="inline-start" />
                    Building
                </Badge>
            )}
            {!isBuilding && isBuilt && <Badge variant="success">Built</Badge>}
            {!isBuilding && !isBuilt && <Badge variant="secondary">Stopped</Badge>}
            {entry.errors.length > 0 && (
                <Badge variant="destructive">{formatCount(entry.errors.length, "error")}</Badge>
            )}
        </>
    );
}

export function ToolScopeBadge({ isScoped }: { isScoped: boolean }) {
    return (
        <Tooltip>
            <TooltipTrigger asChild>
                <Badge variant={isScoped ? "primary" : "outline"} tabIndex={0}>
                    {isScoped ? "Scoped" : "Public"}
                </Badge>
            </TooltipTrigger>
            <TooltipContent>
                {isScoped
                    ? "This tool returns only the data of the person the agent acts as."
                    : "This tool returns the same data to everyone who chats with the agent."}
            </TooltipContent>
        </Tooltip>
    );
}

export function ScenarioCard({ scenario }: { scenario: ProposedScenario }) {
    const showView = useAgentPlannerStore((state) => state.showView);
    const title = scenario.title ?? "";
    const titleId = useId();

    return (
        <article aria-labelledby={titleId} className="flex flex-col gap-1.5 rounded-lg border bg-card px-4 py-4">
            <div className="mb-0.5 flex items-start gap-3">
                <Heading as="h4" variant="subsection" id={titleId} className="min-w-0 flex-1">
                    {title}
                </Heading>
                <Button
                    variant="outline"
                    size="sm"
                    aria-describedby={titleId}
                    onClick={() => showView({ type: "scenario", key: title })}
                >
                    Open
                    <ArrowRight data-icon="inline-end" />
                </Button>
            </div>
            <ScenarioFacts scenario={scenario} />
        </article>
    );
}

export function OwnScenarioCard() {
    const showView = useAgentPlannerStore((state) => state.showView);

    return (
        <article
            aria-labelledby="own-scenario-title"
            className="group relative flex items-center gap-3.5 rounded-lg border border-input px-4 py-3.5 transition-colors hover:bg-muted/60 has-focus-visible:ring-2 has-focus-visible:ring-ring has-focus-visible:ring-offset-2 has-focus-visible:ring-offset-background"
        >
            <span
                aria-hidden="true"
                className="flex size-9 shrink-0 items-center justify-center rounded-lg bg-badge-default-bg text-primary-strong"
            >
                <PenLine className="size-4" />
            </span>
            <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                <Heading as="h3" variant="subsection" id="own-scenario-title">
                    <button
                        type="button"
                        className="inline-flex items-center gap-1.5 text-left outline-none after:absolute after:inset-0 after:rounded-lg"
                        aria-describedby="own-scenario-text"
                        onClick={() => showView({ type: "scenario", key: null })}
                    >
                        Describe your own agent
                        <ArrowRight
                            aria-hidden="true"
                            className="size-4 text-muted-foreground transition-transform group-focus-within:translate-x-1 group-focus-within:text-primary group-hover:translate-x-1 group-hover:text-primary"
                        />
                    </button>
                </Heading>
                <Text id="own-scenario-text" className="text-text-soft">
                    Know what you need? Say it in your own words. The planner asks the same questions and builds it.
                </Text>
            </div>
        </article>
    );
}

export function ScenarioSkeletons() {
    return (
        <div aria-hidden="true" className="flex flex-col gap-2.5">
            {[0, 1, 2].map((index) => (
                <div key={index} className="flex flex-col gap-2.5 rounded-lg border border-dashed px-4 py-3.5">
                    <div className="flex items-center justify-between gap-3">
                        <Skeleton className="h-4 w-[42%]" />
                        <Skeleton className="h-7 w-18" />
                    </div>
                    <Skeleton className="h-3 w-[78%]" />
                    <div className="flex gap-1.5">
                        <Skeleton className="h-5.5 w-16" />
                        <Skeleton className="h-5.5 w-21" />
                        <Skeleton className="h-5.5 w-14" />
                    </div>
                </div>
            ))}
        </div>
    );
}
