import type {
    AiAgentConfiguration,
    AiAgentPlannerAppliedAgent,
    AiAgentToolQuery,
    ProposedScenario,
} from "@/api/generated/server-api";
import { selectAgentChat } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import type {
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

/** A scoped tool returns only the data of the person the agent acts as; any other tool is public. */
export function isToolScoped(scopeParameters: string[], query: string): boolean {
    return scopeParameters.some((name) => usesQueryParameter(query, name));
}

function usesQueryParameter(query: string, name: string): boolean {
    const escapedName = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

    return new RegExp(`\\$${escapedName}(?!\\w)`).test(query);
}

export type ToolSource = { kind: "collection" | "index"; name: string };

/** What the query reads from: `from Orders`, or `from index 'Orders/ByCompany'`. */
export function getToolSource(query: AiAgentToolQuery): ToolSource | null {
    const match = /\bfrom\s+(index\s+)?(?:'([^']+)'|"([^"]+)"|([\w/.@-]+))/i.exec(query.query ?? "");

    if (!match) {
        return null;
    }

    return { kind: match[1] ? "index" : "collection", name: match[2] ?? match[3] ?? match[4] };
}

/** `load` and `include` reach documents of other collections, which the query does not name. */
export function readsRelatedDocuments(query: AiAgentToolQuery): boolean {
    return /\b(load|include)[\s(]/i.test(query.query ?? "");
}

const IRREGULAR_SINGULARS = new Map([
    ["people", "person"],
    ["children", "child"],
    ["men", "man"],
    ["women", "woman"],
]);

/** "Customers" reads as "customer" and "SalesReps" as "sales rep", the person whose document the agent acts for. */
export function toPersonNoun(collection: string): string {
    const words = collection
        .replace(/([a-z])([A-Z])/g, "$1 $2")
        .toLowerCase()
        .split(/[\s_-]+/);
    const lastWord = words.pop() ?? "";

    return [...words, toSingular(lastWord)].join(" ");
}

function toSingular(word: string): string {
    const irregular = IRREGULAR_SINGULARS.get(word);

    if (irregular) {
        return irregular;
    }

    if (word.endsWith("ies")) {
        return `${word.slice(0, -3)}y`;
    }

    if (/(ss|x|z|ch|sh)es$/.test(word)) {
        return word.slice(0, -2);
    }

    return word.endsWith("s") && !word.endsWith("ss") ? word.slice(0, -1) : word;
}

export function describeActsAs(actsAs: string | null | undefined): string {
    if (!actsAs) {
        return "Nobody. The agent only reads data everyone may see.";
    }

    return `${actsAs}. Your backend passes the id of that ${toPersonNoun(actsAs)}'s document, for example ${actsAs}/5.`;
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

export function selectIsAgentSaved(state: Pick<AgentPlannerState, "appliedVersions">, entry: AgentPlanEntry): boolean {
    return state.appliedVersions[entry.name] === entry.version;
}

/** The reasons the server gave for an agent that Save agents did not save. */
export function describeNotSaved(agent: AiAgentPlannerAppliedAgent): string {
    const reasons = [agent.error, ...(agent.errors ?? [])].filter(Boolean).join(" ");

    if (reasons) {
        return reasons;
    }

    return agent.status === "Skipped" ? "It has no instructions yet." : "RavenDB refused the agent.";
}
