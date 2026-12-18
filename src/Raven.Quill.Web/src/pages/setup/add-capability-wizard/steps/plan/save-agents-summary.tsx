import { useState, type ReactNode } from "react";
import {
    Bot,
    CircleX,
    Database,
    IdCard,
    Minus,
    Plus,
    TriangleAlert,
    Users,
    Webhook,
    type LucideIcon,
} from "lucide-react";
import { CopyableCode } from "@/components/data/copyable-code";
import { Badge } from "@/components/shadcn/ui/badge";
import { Button } from "@/components/shadcn/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/shadcn/ui/collapsible";
import { TooltipProvider } from "@/components/shadcn/ui/tooltip";
import { Heading, Text } from "@/components/typography";
import { formatCount, joinList } from "@/lib/format";
import { ToolScopeBadge } from "@/pages/setup/add-capability-wizard/steps/plan/plan-cards";
import { Fact } from "@/pages/setup/add-capability-wizard/steps/plan/scenario-facts";
import { describeToolScope, getAgentScope } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

export function SaveAgentsSummary({ agents, skipped }: { agents: AgentPlanEntry[]; skipped: AgentPlanEntry[] }) {
    return (
        <TooltipProvider>
            {/* Names come from the plan and can be one long word, so any text may break inside a word. */}
            <div className="flex flex-col gap-3 wrap-anywhere">
                <ul aria-label="Agents to save" className="flex max-h-[50vh] flex-col gap-2 overflow-y-auto">
                    {agents.map((entry) => (
                        <SaveAgentItem key={entry.name} entry={entry} />
                    ))}
                </ul>
                {skipped.length > 0 && (
                    <Text variant="muted">
                        Not saved: {joinList(skipped.map((entry) => entry.name))}. The agent creator has not written{" "}
                        {skipped.length === 1 ? "its" : "their"} instructions yet.
                    </Text>
                )}
            </div>
        </TooltipProvider>
    );
}

function SaveAgentItem({ entry }: { entry: AgentPlanEntry }) {
    const agentScope = getAgentScope(entry);
    const tools = entry.config.queries ?? [];
    const unscopedTools = tools
        .filter((tool) => describeToolScope(agentScope, tool.query ?? "")?.isUnscoped)
        .map((tool) => tool.name ?? "");
    const failedTools = entry.errors.map((error) => error.tool ?? "a tool");
    const toolCount = tools.length;
    const actions = entry.config.actions ?? [];
    const summary = [
        formatCount(toolCount, "query tool"),
        ...(actions.length > 0 ? [formatCount(actions.length, "action")] : []),
    ].join(", ");

    return (
        <li className="flex flex-col divide-y rounded-xl border bg-card">
            <div className="flex items-center gap-3 px-4 py-3">
                <span
                    aria-hidden="true"
                    className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-badge-default-bg text-primary-strong"
                >
                    <Bot className="size-4" />
                </span>
                <div className="flex min-w-0 flex-1 flex-col gap-1">
                    <Heading as="h3" variant="subsection">
                        {entry.name}
                    </Heading>
                    <div className="flex flex-wrap gap-x-5 gap-y-1">
                        {entry.scenario?.usedBy && (
                            <Fact icon={Users} label="For">
                                <Text as="span" variant="muted">
                                    {entry.scenario.usedBy}
                                </Text>
                            </Fact>
                        )}
                        <Fact icon={IdCard} label="Acts as">
                            <Text as="span" variant="muted">
                                {agentScope.actsAs ?? "No particular person"}
                            </Text>
                        </Fact>
                    </div>
                </div>
                <Badge variant="outline">{summary}</Badge>
            </div>
            {(tools.length > 0 || actions.length > 0) && (
                <ul className="flex flex-col gap-2.5 px-4 py-3">
                    {tools.map((tool) => (
                        <ToolRow key={tool.name} name={tool.name ?? ""} query={tool.query ?? ""}>
                            <ToolScopeBadge agentScope={agentScope} query={tool.query ?? ""} />
                        </ToolRow>
                    ))}
                    {actions.map((action) => (
                        <SummaryRow key={action.name} icon={Webhook} label={action.name ?? ""}>
                            <Text as="span" variant="muted">
                                Calls a webhook
                            </Text>
                        </SummaryRow>
                    ))}
                </ul>
            )}
            {(unscopedTools.length > 0 || failedTools.length > 0) && (
                <div className="flex flex-col gap-1.5 px-4 py-3">
                    {unscopedTools.length > 0 && (
                        <Text className="flex items-start gap-2 text-warning">
                            <TriangleAlert className="mt-0.75 size-3.5 shrink-0" aria-hidden="true" />
                            {joinList(unscopedTools)} {unscopedTools.length === 1 ? "returns" : "return"} the same data
                            to every user of the agent.
                        </Text>
                    )}
                    {failedTools.length > 0 && (
                        <Text className="flex items-start gap-2 text-badge-destructive-fg">
                            <CircleX className="mt-0.75 size-3.5 shrink-0" aria-hidden="true" />
                            Not saved: {joinList(failedTools)}. The agent creator could not get{" "}
                            {failedTools.length === 1 ? "it" : "them"} accepted.
                        </Text>
                    )}
                </div>
            )}
        </li>
    );
}

/** The operator reads the query to check that it shows no private data, so it opens right in the dialog. */
function ToolRow({ name, query, children }: { name: string; query: string; children: ReactNode }) {
    const [isOpen, setIsOpen] = useState(false);

    return (
        <li>
            <Collapsible open={isOpen} onOpenChange={setIsOpen} className="flex flex-col gap-1.5">
                <div className="flex items-start gap-2">
                    <Database className="mt-0.75 size-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
                    <div className="flex min-w-0 flex-1 flex-wrap items-baseline justify-between gap-x-4 gap-y-0.5">
                        <Text as="span" variant="label">
                            {name}
                        </Text>
                        {children}
                    </div>
                    <CollapsibleTrigger asChild>
                        <Button
                            variant="ghost"
                            size="icon-xs"
                            aria-label={`${isOpen ? "Hide" : "Show"} the query of ${name}`}
                        >
                            {isOpen ? <Minus /> : <Plus />}
                        </Button>
                    </CollapsibleTrigger>
                </div>
                <CollapsibleContent className="pl-5.5">
                    <CopyableCode code={query} copyLabel={`Copy the query of ${name}`} language="sql" />
                </CollapsibleContent>
            </Collapsible>
        </li>
    );
}

function SummaryRow({ icon: Icon, label, children }: { icon: LucideIcon; label: string; children: ReactNode }) {
    return (
        <li className="flex items-start gap-2">
            <Icon className="mt-0.75 size-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
            <div className="flex min-w-0 flex-1 flex-wrap items-baseline justify-between gap-x-4 gap-y-0.5">
                <Text as="span" variant="label">
                    {label}
                </Text>
                {children}
            </div>
        </li>
    );
}
