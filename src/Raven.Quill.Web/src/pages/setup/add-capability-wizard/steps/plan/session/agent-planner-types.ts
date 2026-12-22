import type {
    AiAgentConfiguration,
    AiAgentPlanIssue,
    AiAgentToolError,
    ProposedScenario,
    WebhookBinding,
} from "@/api/generated/server-api";
import type { AgentConfigurationFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";
import type { PlannerAnswersTurn, PlannerReplyTurnOf } from "@/pages/setup/planner/session/planner-turns";

/** An agent's name, or null for the planner's own chat, where the scenarios are proposed. */
export type AgentChatId = string | null;

export type AgentPlannerActivity =
    | { type: "scenarios"; count: number }
    | { type: "instructions" }
    | { type: "tool"; tool: string; outcome: "registered" | "updated" | "removed" }
    /** An attempt failed and the agent creator is still working on the tool. */
    | { type: "retrying"; tool: string; error: string }
    | { type: "rejected"; tool: string | null; error: string }
    | { type: "note"; text: string };

export type AgentPromptTurn = { kind: "prompt"; id: string; text: string };

export type AgentReplyTurn = PlannerReplyTurnOf<AgentPlannerActivity>;

export type AgentTurn = AgentPromptTurn | PlannerAnswersTurn | AgentReplyTurn;

/** What this browser saw of one conversation; the server keeps the whole conversation. */
export type AgentChat = {
    turns: AgentTurn[];
    /** Disconnects this chat's stream. Only a stop request or a discard of the plan ends the turn on the server. */
    abortController: AbortController | null;
    draft: string;
};

/** Why Save agents could not save an agent, and which version of the agent it tried. */
export type AgentApplyFailure = { reason: string; version: number };

export type AgentPlanEntry = {
    name: string;
    scenario: ProposedScenario | null;
    config: AiAgentConfiguration;
    errors: AiAgentToolError[];
    version: number;
};

/** The answers to the questions an agent is built from. */
export type ScenarioAnswers = {
    name: string;
    description: string;
    usedBy: string;
    actsAs: { kind: "collection" | "nobody" | ""; collection: string };
    dataReach: string;
};

export type DataRule = { actsAs: string | null; dataReach: string };

export type ScenarioDraft = {
    answers: ScenarioAnswers;
    /** How many of the questions before the data access rule, in their order, the operator confirmed. */
    confirmedCount: number;
    acceptedRule: DataRule | null;
    refusal?: ScenarioRefusal;
};

/** Why the server refused to build an agent from a scenario's answers. */
export type ScenarioRefusal = {
    reason: string;
    /** The app already has an agent of that name, so the server refuses the name until it is changed. */
    isNameTaken: boolean;
};

/** The suggested scenario's title, or null for the agent the operator describes in their own words. */
export type ScenarioKey = string | null;

export type AgentPlannerView =
    | { type: "plan" }
    | { type: "scenario"; key: ScenarioKey }
    | { type: "agent"; name: string };

export type AgentPlannerState = {
    slug: string | null;
    hasPlan: boolean;
    /** Null until the planner proposed scenarios. */
    scenarios: ProposedScenario[] | null;
    entries: Record<string, AgentPlanEntry>;
    /** Per agent, the tools the agent creator is retrying, with the error of the failed attempt. */
    retrying: Record<string, Record<string, string>>;
    /** What an agent was asked to be built from, until the plan has the agent. */
    pendingScenarios: Record<string, ProposedScenario>;
    proposalChat: AgentChat;
    agentChats: Record<string, AgentChat>;
    drafts: Record<string, ScenarioDraft>;
    edits: Record<string, AgentConfigurationFormData>;
    removals: string[];
    /** Goes up on every Discard, so the agent forms start over from the plan. */
    discardCount: number;
    /** Goes up when Save plan finds an invalid agent, so its form mounts again and shows the errors of every field. */
    validationRequestCount: number;
    /** The webhooks of each agent's actions. They never go to the plan, only with Save agents. */
    actionBindings: Record<string, Record<string, WebhookBinding>>;
    saveIssues: Record<string, AiAgentPlanIssue[]>;
    /** The agents the last Save agents could not save. */
    applyFailures: Record<string, AgentApplyFailure>;
    isSaving: boolean;
    isApplying: boolean;
    isStartingOver: boolean;
    view: AgentPlannerView;
    isChatOpen: boolean;
};
