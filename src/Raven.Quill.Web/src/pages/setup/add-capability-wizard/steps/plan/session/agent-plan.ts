import type { AiAgentConfiguration, AiAgentPlannerAppliedAgent, ProposedScenario } from "@/api/generated/server-api";
import { joinList } from "@/lib/format";
import { selectAgentChat } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import type {
    AgentApplyFailure,
    AgentChatId,
    AgentPlanEntry,
    AgentPlannerState,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { getLatestReply, isChatWorking } from "@/pages/setup/planner/session/planner-turns";

const NO_SCOPE: string[] = [];

/** Save agents skips an agent without instructions, so only its instructions make an agent built. */
export function isAgentBuilt(entry: AgentPlanEntry): boolean {
    return Boolean(entry.config.systemPrompt?.trim());
}

export function countTools(config: AiAgentConfiguration): number {
    return config.queries?.length ?? 0;
}

/** The parameters the model cannot set: the id of the person the agent acts as. */
export function getScopeParameters(config: Pick<AiAgentConfiguration, "parameters">): string[] {
    const names = (config.parameters ?? [])
        .filter((parameter) => parameter.sendToModel === false && parameter.name)
        .map((parameter) => parameter.name ?? "");

    return names.length > 0 ? names : NO_SCOPE;
}

/** Who the agent acts as, from its scenario, and the parameters that carry that person's id. */
export type AgentScope = { actsAs: string | null; scopeParameters: string[] };

export function getAgentScope(entry: AgentPlanEntry): AgentScope {
    return { actsAs: entry.scenario?.actsAs ?? null, scopeParameters: getScopeParameters(entry.config) };
}

export type ToolScope = { isUnscoped: boolean; label: string; description: string };

/**
 * Says only whether the query text contains a scope parameter, never how the query uses it: a guess at what the
 * query returns can be wrong, so the operator reads the query. A tool of an agent that acts as no particular person
 * has no scope.
 */
export function describeToolScope({ actsAs, scopeParameters }: AgentScope, query: string): ToolScope | null {
    if (scopeParameters.length === 0) {
        return actsAs ? describeMissingScopeParameter(actsAs) : null;
    }

    const usedParameters = scopeParameters
        .filter((name) => containsQueryParameter(query, name))
        .map((name) => `$${name}`);

    if (usedParameters.length > 0) {
        return {
            isUnscoped: false,
            label: `Uses ${formatUsedParameters(usedParameters)}`,
            description: `The query uses ${joinList(usedParameters)}, which your backend passes and the model cannot change. Read the query to see how.`,
        };
    }

    const parameters = scopeParameters.map((name) => `$${name}`).join(" or ");

    return {
        isUnscoped: true,
        label: "Unscoped",
        description: `The query does not use ${parameters}. It returns the same data to every user of the agent.`,
    };
}

/** The badge stays short: past two parameters it names the first and counts the rest. Its tooltip names them all. */
function formatUsedParameters(parameters: string[]): string {
    if (parameters.length <= 2) {
        return parameters.join(", ");
    }

    return `${parameters[0]} +${parameters.length - 1}`;
}

function describeMissingScopeParameter(actsAs: string): ToolScope {
    return {
        isUnscoped: true,
        label: "Unscoped",
        description: `The agent acts as ${actsAs}, but no parameter with Send to model off carries their id. The query returns the same data to every user of the agent.`,
    };
}

function containsQueryParameter(query: string, name: string): boolean {
    const escapedName = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

    return new RegExp(`\\$${escapedName}(?!\\w)`).test(query);
}

export function describeActsAs(actsAs: string | null | undefined): string {
    if (!actsAs) {
        return "No particular person. Every user of the agent sees the same data.";
    }

    return `${actsAs}. Your backend passes the id of that person's document, for example ${actsAs}/5.`;
}

export function selectRegisteredEntries(state: Pick<AgentPlannerState, "entries">): AgentPlanEntry[] {
    return Object.values(state.entries);
}

export function selectBuiltAgents(state: Pick<AgentPlannerState, "entries">): AgentPlanEntry[] {
    return selectRegisteredEntries(state).filter(isAgentBuilt);
}

/** A suggested scenario that already became an agent is listed with the agents, not with the suggestions. */
export function selectOpenScenarios(state: AgentPlannerState): ProposedScenario[] {
    const builtTitles = new Set(
        [...Object.values(state.entries).map((entry) => entry.scenario), ...Object.values(state.pendingScenarios)].map(
            (scenario) => scenario?.title,
        ),
    );

    return (state.scenarios ?? []).filter((scenario) => !builtTitles.has(scenario.title));
}

/** Only this page keeps the webhooks of the actions, so a reload loses them and Save agents would fail. */
export function selectAgentsWithoutWebhooks(state: Pick<AgentPlannerState, "entries" | "actionBindings">): string[] {
    return selectBuiltAgents(state)
        .filter((entry) => {
            const boundActions = new Set(
                Object.keys(state.actionBindings[entry.name] ?? {}).map((action) => action.toLowerCase()),
            );

            return (entry.config.actions ?? []).some((action) => !boundActions.has((action.name ?? "").toLowerCase()));
        })
        .map((entry) => entry.name);
}

export function selectWorkingChats(state: AgentPlannerState): AgentChatId[] {
    const agents = Object.entries(state.agentChats)
        .filter(([, chat]) => isChatWorking(chat))
        .map(([agent]) => agent);

    return isChatWorking(state.proposalChat) ? [null, ...agents] : agents;
}

export function selectIsAnyChatWorking(state: AgentPlannerState): boolean {
    return selectWorkingChats(state).length > 0;
}

export function selectIsChatWorking(state: AgentPlannerState, chatId: AgentChatId): boolean {
    return isChatWorking(selectAgentChat(state, chatId));
}

/** A question about a built agent is not a build: the agent stays built while its creator answers. */
export function selectIsBuilding(state: AgentPlannerState, agent: string): boolean {
    const chat = selectAgentChat(state, agent);
    const entry = state.entries[agent];

    if (!isChatWorking(chat)) {
        return false;
    }

    return !entry || !isAgentBuilt(entry) || Boolean(getLatestReply(chat.turns)?.isOpening);
}

export function selectUnsavedCount(state: Pick<AgentPlannerState, "edits" | "removals">): number {
    return new Set([...Object.keys(state.edits), ...state.removals]).size;
}

/** No turn may start meanwhile: what the agents change would go stale under the operator's unsaved edits. */
export function selectHasUnsavedEdits(state: Pick<AgentPlannerState, "edits" | "removals">): boolean {
    return selectUnsavedCount(state) > 0;
}

/** The server keeps the plan, but the chats, the answers and the action webhooks live only in this page. */
export function selectHasPageOnlyWork(state: AgentPlannerState): boolean {
    return (
        state.proposalChat.turns.length > 0 ||
        Object.values(state.agentChats).some((chat) => chat.turns.length > 0) ||
        Object.keys(state.drafts).length > 0 ||
        Object.keys(state.actionBindings).length > 0
    );
}

export function selectHasSession(state: AgentPlannerState): boolean {
    return state.hasPlan || state.proposalChat.turns.length > 0;
}

/** An agent that has not started building has no chat yet, so its view shows the planner's chat. */
export function selectShownChatId(state: AgentPlannerState): AgentChatId {
    const { view } = state;

    if (view.type !== "agent") {
        return null;
    }

    return view.name in state.entries || view.name in state.agentChats ? view.name : null;
}

/** A failure is about the version Save agents tried, so a changed agent no longer shows it. */
export function selectApplyFailure(
    state: Pick<AgentPlannerState, "applyFailures" | "entries">,
    agent: string,
): AgentApplyFailure | null {
    const failure = state.applyFailures[agent];

    if (!failure || failure.version !== state.entries[agent]?.version) {
        return null;
    }

    return failure;
}

export function selectApplyFailedAgents(state: Pick<AgentPlannerState, "applyFailures" | "entries">): string[] {
    return Object.keys(state.applyFailures).filter((agent) => selectApplyFailure(state, agent) !== null);
}

/** The reasons the server gave for an agent that Save agents did not save. */
export function describeNotSaved(agent: AiAgentPlannerAppliedAgent): string {
    const reasons = [agent.error, ...(agent.errors ?? [])].filter(Boolean).join(" ");

    if (reasons) {
        return reasons;
    }

    return agent.status === "Skipped" ? "It has no instructions yet." : "RavenDB refused the agent.";
}
