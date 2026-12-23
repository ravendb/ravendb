import type { ReactNode } from "react";
import { MessageSquare, Sparkles, Trash2, Undo2 } from "lucide-react";
import type { AiAgentToolError, ProposedScenario } from "@/api/generated/server-api";
import { Alert, AlertDescription } from "@/components/shadcn/ui/alert";
import { Badge } from "@/components/shadcn/ui/badge";
import { Button } from "@/components/shadcn/ui/button";
import { Spinner } from "@/components/shadcn/ui/spinner";
import { Heading, Text } from "@/components/typography";
import { upperFirst } from "@/lib/format";
import {
    useAgentPlannerWorkspace,
    useCanEditAgent,
    useCanSendMessage,
} from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { AgentPlanForm } from "@/pages/setup/add-capability-wizard/steps/plan/agent-plan-form";
import { AgentPlannerUnsavedBar } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-unsaved-bar";
import { AgentBadges, ToolScopeBadge } from "@/pages/setup/add-capability-wizard/steps/plan/plan-cards";
import { PlanSection } from "@/pages/setup/add-capability-wizard/steps/plan/plan-section";
import { PlannedAgentTestButton } from "@/pages/setup/add-capability-wizard/steps/plan/planned-agent-test-button";
import { ExampleQuestions } from "@/pages/setup/add-capability-wizard/steps/plan/scenario-facts";
import {
    describeActsAs,
    getAgentScope,
    isAgentBuilt,
    selectApplyFailure,
    selectIsBuilding,
    selectIsChatWorking,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { selectAgentChat } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import { askPlanner, FIX_PROMPT } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    PLAN_VIEW,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type {
    AgentApplyFailure,
    AgentPlanEntry,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    createScenarioDraft,
    toDataRule,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { PlannerBreadcrumb } from "@/pages/setup/planner/planner-breadcrumb";
import { PlannerStatusLine } from "@/pages/setup/planner/planner-status-line";
import { PlannerEditsDisabledNote } from "@/pages/setup/planner/planner-unsaved-bar";
import { getLatestReply, type PlannerTurnStatus } from "@/pages/setup/planner/session/planner-turns";

const NO_ERRORS: AiAgentToolError[] = [];

const NO_RETRIES: Record<string, string> = {};

export function AgentView({ name }: { name: string }) {
    const showView = useAgentPlannerStore((state) => state.showView);
    const entry = useAgentPlannerStore((state) => state.entries[name]);
    const pendingScenario = useAgentPlannerStore((state) => state.pendingScenarios[name]);
    const scenario = entry?.scenario ?? pendingScenario ?? null;

    return (
        <div className="mx-auto flex w-full max-w-280 flex-col gap-4 px-4 py-5 2xl:px-7">
            <PlannerBreadcrumb items={[{ label: "Plan", onClick: () => showView(PLAN_VIEW) }]}>
                <span className="text-foreground">Agent: {name}</span>
            </PlannerBreadcrumb>
            {entry ? <PlannedAgent entry={entry} /> : <UnregisteredAgent name={name} scenario={scenario} />}
        </div>
    );
}

function PlannedAgent({ entry }: { entry: AgentPlanEntry }) {
    const { composerRef } = useAgentPlannerWorkspace();
    const setChatOpen = useAgentPlannerStore((state) => state.setChatOpen);
    const toggleRemoval = useAgentPlannerStore((state) => state.toggleRemoval);
    const isRemoved = useAgentPlannerStore((state) => state.removals.includes(entry.name));
    const isWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, entry.name));
    const isBuilding = useAgentPlannerStore((state) => selectIsBuilding(state, entry.name));
    const applyFailure = useAgentPlannerStore((state) => selectApplyFailure(state, entry.name));
    const formKey = useAgentPlannerStore(
        (state) => `${state.discardCount}-${state.validationRequestCount}-${entry.version}`,
    );
    const canEdit = useCanEditAgent(entry.name);
    const canSendMessage = useCanSendMessage(entry.name);
    const isBuilt = isAgentBuilt(entry) && !isBuilding;
    const canFix = isBuilt && (entry.errors.length > 0 || applyFailure !== null);

    const askAboutIt = () => {
        setChatOpen(true);
        requestAnimationFrame(() => composerRef.current?.focus());
    };

    return (
        <>
            <AgentHeader
                name={entry.name}
                badges={<AgentBadges entry={entry} />}
                description={
                    isBuilt &&
                    "This is the agent the creator built from your answers. Change it below; nothing reaches the plan until you save."
                }
                actions={
                    <>
                        {canFix ? (
                            <Button
                                variant="outline"
                                disabled={!canSendMessage}
                                onClick={() => void askPlanner(entry.name, composeFixPrompt(entry, applyFailure))}
                            >
                                <Sparkles data-icon="inline-start" className="text-primary-strong" />
                                Fix it
                            </Button>
                        ) : (
                            <Button variant="outline" disabled={!canSendMessage} onClick={askAboutIt}>
                                <MessageSquare data-icon="inline-start" />
                                Ask about it
                            </Button>
                        )}
                        <PlannedAgentTestButton entry={entry} size="default" />
                        <Button variant="outline" disabled={!canEdit} onClick={() => toggleRemoval(entry.name)}>
                            {isRemoved ? (
                                <Undo2 data-icon="inline-start" />
                            ) : (
                                <Trash2 data-icon="inline-start" className="text-destructive" />
                            )}
                            {isRemoved ? "Keep in the plan" : "Remove"}
                        </Button>
                    </>
                }
            />
            {isWorking && <PlannerEditsDisabledNote />}
            {applyFailure && !isRemoved && (
                <PlannerStatusLine
                    tone="problem"
                    title="This agent was not saved"
                    text={`${toSentence(applyFailure.reason)} Change it below or select Fix it, then save the agents again.`}
                />
            )}
            {isRemoved && (
                <Alert variant="warning" role="note">
                    <Trash2 aria-hidden="true" />
                    <AlertDescription>Save plan removes this agent.</AlertDescription>
                </Alert>
            )}
            <AgentPlannerUnsavedBar />
            <AgentSummary scenario={entry.scenario} errors={entry.errors} />
            {isBuilt ? (
                <AgentPlanForm key={formKey} entry={entry} isDisabled={!canEdit || isRemoved} />
            ) : (
                <AgentTools entry={entry} />
            )}
        </>
    );
}

function composeFixPrompt(entry: AgentPlanEntry, applyFailure: AgentApplyFailure | null): string {
    if (!applyFailure) {
        return FIX_PROMPT;
    }

    const saveFix = `Save agents could not save this agent to the app: ${toSentence(applyFailure.reason)} Change the agent so it can be saved.`;

    return entry.errors.length > 0 ? `${FIX_PROMPT} ${saveFix}` : saveFix;
}

function toSentence(text: string): string {
    const sentence = upperFirst(text.trim());

    return /[.!?]$/.test(sentence) ? sentence : `${sentence}.`;
}

function UnregisteredAgent({ name, scenario }: { name: string; scenario: ProposedScenario | null }) {
    const chat = useAgentPlannerStore((state) => selectAgentChat(state, name));
    const isWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, name));
    const isSuggested = useAgentPlannerStore(
        (state) => scenario !== null && state.scenarios?.some((suggested) => suggested.title === scenario.title),
    );
    const showView = useAgentPlannerStore((state) => state.showView);
    const dropPendingScenario = useAgentPlannerStore((state) => state.dropPendingScenario);
    const saveScenarioDraft = useAgentPlannerStore((state) => state.saveScenarioDraft);
    const buildEnding = describeBuildEnding(getLatestReply(chat.turns)?.status);

    const changeAnswers = () => {
        dropPendingScenario(name);

        if (isSuggested && scenario?.title) {
            showView({ type: "scenario", key: scenario.title });
            return;
        }

        const draft = createScenarioDraft(scenario ? { ...scenario, title: name } : null);
        saveScenarioDraft(null, scenario ? { ...draft, acceptedRule: toDataRule(draft.answers) } : draft);
        showView({ type: "scenario", key: null });
    };

    return (
        <>
            <AgentHeader
                name={name}
                badges={
                    isWorking ? (
                        <Badge variant="info">
                            <Spinner data-icon="inline-start" />
                            Building
                        </Badge>
                    ) : (
                        <Badge variant="secondary">Stopped</Badge>
                    )
                }
            />
            {isWorking ? (
                <PlannerEditsDisabledNote />
            ) : (
                <PlannerStatusLine
                    {...buildEnding}
                    action={
                        <Button variant="outline" size="sm" onClick={changeAnswers}>
                            Change the answers
                        </Button>
                    }
                />
            )}
            <AgentSummary scenario={scenario} errors={NO_ERRORS} />
        </>
    );
}

function describeBuildEnding(status: PlannerTurnStatus | undefined) {
    if (status === "failed") {
        return {
            tone: "problem",
            title: "The build failed",
            text: "Read why in the chat. Change the answers, or ask the agent creator to try again.",
        } as const;
    }

    return {
        tone: "idle",
        title: "The build stopped",
        text: "The agent creator stopped before it registered this agent. Change the answers, or ask it in the chat to continue.",
    } as const;
}

function AgentHeader({
    name,
    badges,
    description,
    actions,
}: {
    name: string;
    badges: ReactNode;
    description?: ReactNode;
    actions?: ReactNode;
}) {
    return (
        <div className="flex flex-wrap items-start gap-x-6 gap-y-3">
            <div className="flex min-w-0 flex-[1_1_20rem] flex-col gap-1">
                <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                    <Heading as="h2" variant="section">
                        {name}
                    </Heading>
                    {badges}
                </div>
                {description && <Text className="max-w-[72ch] text-text-soft">{description}</Text>}
            </div>
            {actions && <div className="ml-auto flex flex-wrap gap-2">{actions}</div>}
        </div>
    );
}

function AgentSummary({ scenario, errors }: { scenario: ProposedScenario | null; errors: AiAgentToolError[] }) {
    if (!scenario && errors.length === 0) {
        return null;
    }

    return (
        <dl className="divide-y border-y">
            {scenario && (
                <>
                    <SummaryRow label="Scenario">
                        {scenario.exampleQuestions.length > 0 ? (
                            <>
                                <Text as="span" className="text-text-soft">
                                    {scenario.title}. People ask:
                                </Text>
                                <ExampleQuestions questions={scenario.exampleQuestions} />
                            </>
                        ) : (
                            <Text as="span" className="text-text-soft">
                                Described by you.
                            </Text>
                        )}
                    </SummaryRow>
                    <SummaryRow label="Answers">
                        <Text as="span" className="text-text-soft">
                            Who uses it: {scenario.usedBy}
                        </Text>
                        <Text as="span" className="text-text-soft">
                            Acts as: {describeActsAs(scenario.actsAs)}
                        </Text>
                        <Text as="span" className="text-text-soft">
                            May reach: {scenario.dataReach}
                        </Text>
                    </SummaryRow>
                </>
            )}
            {errors.length > 0 && (
                <SummaryRow label="Errors">
                    {errors.map((error) => (
                        <Text key={error.tool ?? ""} as="span" className="text-badge-destructive-fg">
                            {error.tool ?? "A tool"}: the agent creator could not get this tool accepted. {error.error}
                        </Text>
                    ))}
                </SummaryRow>
            )}
        </dl>
    );
}

function SummaryRow({ label, children }: { label: string; children: ReactNode }) {
    return (
        <div className="grid grid-cols-[7rem_minmax(0,1fr)] gap-x-4 gap-y-1 py-2.5">
            <dt>
                <Text as="span" variant="muted">
                    {label}
                </Text>
            </dt>
            <dd className="flex min-w-0 flex-col gap-1">{children}</dd>
        </div>
    );
}

function AgentTools({ entry }: { entry: AgentPlanEntry }) {
    const retrying = useAgentPlannerStore((state) => state.retrying[entry.name] ?? NO_RETRIES);
    const tools = entry.config.queries ?? [];
    const toolNames = new Set(tools.map((tool) => tool.name));
    const retryingTools = Object.entries(retrying).filter(([tool]) => !toolNames.has(tool));
    const agentScope = getAgentScope(entry);

    if (tools.length + retryingTools.length === 0) {
        return null;
    }

    return (
        <PlanSection title="Agent tools" count={tools.length}>
            {tools.map((tool) => (
                <ToolCard key={tool.name} name={tool.name ?? ""}>
                    <Badge variant="success">Registered</Badge>
                    <ToolScopeBadge agentScope={agentScope} query={tool.query ?? ""} />
                </ToolCard>
            ))}
            {retryingTools.map(([tool, error]) => (
                <ToolCard key={tool} name={tool} reason={error}>
                    <Badge variant="warning">Refused, retrying</Badge>
                </ToolCard>
            ))}
        </PlanSection>
    );
}

function ToolCard({ name, reason, children }: { name: string; reason?: string; children: ReactNode }) {
    return (
        <article className="flex flex-col gap-1.5 rounded-lg border bg-card px-3.5 py-2.5">
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
                <Text as="span" variant="code">
                    {name}
                </Text>
                <div className="ml-auto flex flex-wrap gap-1.5">{children}</div>
            </div>
            {reason && (
                <Text variant="caption" className="text-badge-warning-fg">
                    {reason}
                </Text>
            )}
        </article>
    );
}
