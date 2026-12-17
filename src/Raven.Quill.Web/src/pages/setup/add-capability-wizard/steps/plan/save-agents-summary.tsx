import { Bot, CircleX, Database, IdCard, TriangleAlert, Users, Webhook, type LucideIcon } from "lucide-react";
import type { AiAgentToolQuery } from "@/api/generated/server-api";
import { Badge } from "@/components/shadcn/ui/badge";
import { TooltipProvider } from "@/components/shadcn/ui/tooltip";
import { Heading, Text } from "@/components/typography";
import { formatCount, joinList } from "@/lib/format";
import { Fact } from "@/pages/setup/add-capability-wizard/steps/plan/scenario-facts";
import {
    getScopeParameters,
    getToolSource,
    isToolScoped,
    readsRelatedDocuments,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

type DataRead = { label: string; isScoped: boolean };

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
    const actsAs = entry.scenario?.actsAs ?? null;
    const reads = getDataReads(entry);
    const isReadingRelatedDocuments = (entry.config.queries ?? []).some(readsRelatedDocuments);
    const wide = actsAs ? reads.filter((read) => !read.isScoped).map((read) => read.label) : [];
    const failedTools = entry.errors.map((error) => error.tool ?? "a tool");
    const toolCount = entry.config.queries?.length ?? 0;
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
                                {actsAs ?? "Nobody"}
                            </Text>
                        </Fact>
                    </div>
                </div>
                <Badge variant="outline">{summary}</Badge>
            </div>
            {(reads.length > 0 || actions.length > 0) && (
                <ul className="flex flex-col gap-2.5 px-4 py-3">
                    {reads.map((read) => (
                        <SummaryRow key={read.label} icon={Database} label={read.label}>
                            {read.isScoped && actsAs ? "Filtered by the person it acts as" : "All documents"}
                        </SummaryRow>
                    ))}
                    {isReadingRelatedDocuments && (
                        <SummaryRow icon={Database} label="Related documents">
                            The documents its tools load or include
                        </SummaryRow>
                    )}
                    {actions.map((action) => (
                        <SummaryRow key={action.name} icon={Webhook} label={action.name ?? ""}>
                            Calls a webhook
                        </SummaryRow>
                    ))}
                </ul>
            )}
            {(wide.length > 0 || failedTools.length > 0) && (
                <div className="flex flex-col gap-1.5 px-4 py-3">
                    {wide.length > 0 && (
                        <Text className="flex items-start gap-2 text-warning">
                            <TriangleAlert className="mt-0.75 size-3.5 shrink-0" aria-hidden="true" />
                            Anyone who chats with this agent can read every document in {joinList(wide)}.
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

function SummaryRow({ icon: Icon, label, children }: { icon: LucideIcon; label: string; children: string }) {
    return (
        <li className="flex items-start gap-2">
            <Icon className="mt-0.75 size-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
            <div className="flex min-w-0 flex-1 flex-wrap items-baseline justify-between gap-x-4 gap-y-0.5">
                <Text as="span" variant="label">
                    {label}
                </Text>
                <Text as="span" variant="muted">
                    {children}
                </Text>
            </div>
        </li>
    );
}

/** A source counts as scoped only when every tool that reads it uses the scope. */
function getDataReads(entry: AgentPlanEntry): DataRead[] {
    const scopeParameters = getScopeParameters(entry.config);
    const reads = new Map<string, DataRead>();

    for (const tool of entry.config.queries ?? []) {
        const label = describeToolSource(tool);
        const isScoped = isToolScoped(scopeParameters, tool.query ?? "");

        reads.set(label, { label, isScoped: (reads.get(label)?.isScoped ?? true) && isScoped });
    }

    return [...reads.values()];
}

function describeToolSource(tool: AiAgentToolQuery): string {
    const source = getToolSource(tool);

    if (!source) {
        return `Tool ${tool.name ?? ""}`;
    }

    return source.kind === "index" ? `Index ${source.name}` : source.name;
}
