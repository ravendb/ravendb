import type {
    AiAgentConfiguration,
    AiAgentPlanGetResponse,
    AiAgentPlannerFrame,
    AiAgentToolError,
} from "@/api/generated/server-api";
import type {
    AgentChat,
    AgentChatId,
    AgentPlanEntry,
    AgentPlannerActivity,
    AgentPlannerState,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    endReplyTurn,
    failTurn,
    isChatWorking,
    toPlannerQuestion,
    updateReplyTurn,
    type PlannerTurnEnding,
} from "@/pages/setup/planner/session/planner-turns";

export const EMPTY_AGENT_CHAT: AgentChat = { turns: [], abortController: null, draft: "" };

export function selectAgentChat(
    state: Pick<AgentPlannerState, "proposalChat" | "agentChats">,
    chatId: AgentChatId,
): AgentChat {
    return chatId === null ? state.proposalChat : (state.agentChats[chatId] ?? EMPTY_AGENT_CHAT);
}

export function updateAgentChat(
    state: AgentPlannerState,
    chatId: AgentChatId,
    update: (chat: AgentChat) => AgentChat,
): Partial<AgentPlannerState> {
    if (chatId === null) {
        return { proposalChat: update(state.proposalChat) };
    }

    return { agentChats: { ...state.agentChats, [chatId]: update(selectAgentChat(state, chatId)) } };
}

export function omitKey<Value>(record: Record<string, Value>, key: string): Record<string, Value> {
    if (!(key in record)) {
        return record;
    }

    return Object.fromEntries(Object.entries(record).filter(([name]) => name !== key));
}

/** A frame belongs to its chat's last turn, the reply its stream opened. */
export function applyAgentPlannerFrame(
    state: AgentPlannerState,
    chatId: AgentChatId,
    frame: AiAgentPlannerFrame,
): Partial<AgentPlannerState> {
    const addActivity = (...activity: AgentPlannerActivity[]) =>
        updateAgentChat(state, chatId, (chat) => ({
            ...chat,
            turns: updateReplyTurn(chat.turns, (turn) => ({ ...turn, activity: [...turn.activity, ...activity] })),
        }));

    switch (frame.type) {
        case "scenarios":
            return {
                scenarios: frame.proposal.scenarios,
                ...addActivity({ type: "scenarios", count: frame.proposal.scenarios.length }),
            };

        case "agent": {
            const previous = state.entries[frame.agent];
            const toolNames = new Set((frame.config.queries ?? []).map((query) => query.name ?? ""));
            const entry: AgentPlanEntry = {
                name: frame.agent,
                scenario: previous?.scenario ?? state.pendingScenarios[frame.agent] ?? null,
                config: frame.config,
                errors: (previous?.errors ?? []).filter((error) => !toolNames.has(error.tool ?? "")),
                version: frame.version,
            };

            return {
                entries: { ...state.entries, [frame.agent]: entry },
                pendingScenarios: omitKey(state.pendingScenarios, frame.agent),
                retrying: {
                    ...state.retrying,
                    [frame.agent]: Object.fromEntries(
                        Object.entries(state.retrying[frame.agent] ?? {}).filter(([tool]) => !toolNames.has(tool)),
                    ),
                },
                ...addActivity(...describeConfigChanges(previous?.config, frame.config)),
            };
        }

        case "transientToolError":
            return {
                retrying: {
                    ...state.retrying,
                    [frame.agent]: { ...state.retrying[frame.agent], [frame.tool]: frame.error },
                },
                ...addActivity({ type: "retrying", tool: frame.tool, error: frame.error }),
            };

        case "rejectedTool": {
            const entry = state.entries[frame.agent];
            const tool = frame.tool ?? null;
            const error: AiAgentToolError = { tool, error: frame.error, query: frame.query ?? null };

            return {
                entries: entry
                    ? {
                          ...state.entries,
                          [frame.agent]: {
                              ...entry,
                              errors: [...entry.errors.filter((known) => (known.tool ?? null) !== tool), error],
                          },
                      }
                    : state.entries,
                retrying: tool
                    ? { ...state.retrying, [frame.agent]: omitKey(state.retrying[frame.agent] ?? {}, tool) }
                    : state.retrying,
                ...addActivity({ type: "rejected", tool, error: frame.error }),
            };
        }

        case "note":
            return addActivity({ type: "note", text: frame.text });

        case "reply":
            return updateAgentChat(state, chatId, (chat) => ({
                ...chat,
                turns: updateReplyTurn(chat.turns, (turn) => ({
                    ...turn,
                    reply: frame.reply?.trim() || null,
                    gaps: frame.gaps ?? [],
                    questions: (frame.openQuestions ?? []).map(toPlannerQuestion),
                })),
            }));

        case "done":
            return {
                hasPlan: true,
                ...updateAgentChat(state, chatId, (chat) => ({
                    ...chat,
                    turns: updateReplyTurn(chat.turns, (turn) => ({ ...turn, status: "done" })),
                })),
            };

        case "error":
            return {
                hasPlan: state.hasPlan || Boolean(frame.planId),
                ...updateAgentChat(state, chatId, (chat) => ({
                    ...chat,
                    turns: updateReplyTurn(chat.turns, (turn) => failTurn(turn, frame.message, frame.code ?? null)),
                })),
            };
    }
}

/** Whatever the ending, nothing retries the agent's tools any more. */
export function endAgentPlannerTurn(
    state: AgentPlannerState,
    chatId: AgentChatId,
    ending: PlannerTurnEnding,
): Partial<AgentPlannerState> {
    return {
        ...updateAgentChat(state, chatId, (chat) => ({
            ...chat,
            turns: endReplyTurn(chat.turns, ending),
            abortController: null,
        })),
        retrying: chatId === null ? state.retrying : omitKey(state.retrying, chatId),
    };
}

/** A read sent before a frame arrived can answer after it; an agent still building keeps what it said since. */
export function applyStoredAgentPlan(
    state: AgentPlannerState,
    { plan, proposal }: AiAgentPlanGetResponse,
): Partial<AgentPlannerState> {
    const entries = Object.fromEntries(
        Object.entries(plan.entries ?? {})
            .filter(([, entry]) => entry.status !== "Removed")
            .map(([name, entry]): [string, AgentPlanEntry] => [
                name,
                {
                    name,
                    scenario: entry.scenario ?? null,
                    config: entry.config ?? {},
                    errors: entry.errors ?? [],
                    version: entry.version ?? 1,
                },
            ]),
    );

    for (const local of Object.values(state.entries)) {
        const stored = entries[local.name];
        const isBuilding = isChatWorking(selectAgentChat(state, local.name));

        if (isBuilding && (!stored || stored.version < local.version)) {
            entries[local.name] = local;
        }
    }

    return {
        hasPlan: true,
        scenarios: proposal?.scenarios ?? state.scenarios,
        entries,
        pendingScenarios: Object.fromEntries(
            Object.entries(state.pendingScenarios).filter(([name]) => !(name in entries)),
        ),
    };
}

function describeConfigChanges(
    previous: AiAgentConfiguration | undefined,
    next: AiAgentConfiguration,
): AgentPlannerActivity[] {
    const activity: AgentPlannerActivity[] = [];
    const before = new Map((previous?.queries ?? []).map((query) => [query.name ?? "", query]));
    const after = new Map((next.queries ?? []).map((query) => [query.name ?? "", query]));

    if (next.systemPrompt && next.systemPrompt !== previous?.systemPrompt) {
        activity.push({ type: "instructions" });
    }

    for (const [tool, query] of after) {
        const known = before.get(tool);

        if (!known) {
            activity.push({ type: "tool", tool, outcome: "registered" });
        } else if (JSON.stringify(known) !== JSON.stringify(query)) {
            activity.push({ type: "tool", tool, outcome: "updated" });
        }
    }

    for (const tool of before.keys()) {
        if (!after.has(tool)) {
            activity.push({ type: "tool", tool, outcome: "removed" });
        }
    }

    return activity;
}
