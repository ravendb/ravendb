import type {
    AgentSummaryResponse,
    AiAgentParameterPolicy,
    AiAgentParameterValueType,
} from "@/api/generated/server-api";
import { z } from "zod";

export const AGENT_PARAMETER_TYPES: AiAgentParameterValueType[] = [
    "Default",
    "String",
    "Number",
    "Boolean",
    "ArrayOfString",
    "ArrayOfNumber",
    "ArrayOfBoolean",
    "Null",
] as const;

export const AGENT_PARAMETER_POLICIES: AiAgentParameterPolicy[] = ["Default", "ForbidModelGeneration"] as const;

// Tri-state for the optional boolean query-tool options ("Default" lets the server decide).
export const QUERY_TOOL_OPTION_CHOICES = ["Default", "True", "False"] as const;

// How much of a webhook's response may be fed back to the model. The server defaults to 4 KB when the
// binding leaves it empty; these bounds are the form's own, since the API does not range-check the field.
export const DEFAULT_ACTION_RESPONSE_BYTES = 4 * 1024;
const MIN_ACTION_RESPONSE_BYTES = 256;
const MAX_ACTION_RESPONSE_BYTES = 64 * 1024;

const agentParameterSchema = z.object({
    name: z.string().trim().min(1, "Parameter name is required"),
    type: z.enum(AGENT_PARAMETER_TYPES),
    description: z.string(),
    policy: z.enum(AGENT_PARAMETER_POLICIES),
    isSendToModel: z.boolean(),
    // UI-only: whether the card starts expanded; stripped before the API call.
    isInitiallyExpanded: z.boolean(),
});

// Parameters stay optional: parameterless queries are valid, and the provision payload
// falls back to a "{}" sample object when both fields are empty (see agent-config-form.ts).
const agentQueryToolSchema = z.object({
    name: z
        .string()
        .trim()
        .min(1, "Tool name is required")
        .regex(/^[a-zA-Z0-9_-]+$/, "Tool name can only contain letters, numbers, underscores and hyphens"),
    description: z.string().trim().min(1, "Description is required"),
    query: z.string().trim().min(1, "Query is required"),
    parametersSampleObject: z.string(),
    parametersSchema: z.string(),
    isStrict: z.boolean(),
    allowModelQueries: z.enum(QUERY_TOOL_OPTION_CHOICES),
    addToInitialContext: z.enum(QUERY_TOOL_OPTION_CHOICES),
    isInitiallyExpanded: z.boolean(),
});

// An action the LLM can trigger, together with the webhook Quill calls for it. The two are
// edited as one row so they cannot drift apart — the server rejects an action without a
// binding, and a binding without an action.
const agentActionSchema = z
    .object({
        name: z
            .string()
            .trim()
            .min(1, "Action name is required")
            .regex(/^[a-zA-Z0-9_-]+$/, "Action name can only contain letters, numbers, underscores and hyphens"),
        description: z.string().trim().min(1, "Description is required"),
        parametersSampleObject: z.string(),
        parametersSchema: z.string(),
        isStrict: z.boolean(),
        url: z
            .string()
            .trim()
            .min(1, "Webhook URL is required")
            .refine(isHttpUrl, "Webhook URL must be an absolute http:// or https:// address"),
        secret: z.string(),
        maxResponseSize: z
            .number()
            .int()
            .min(MIN_ACTION_RESPONSE_BYTES, `Cap must be at least ${MIN_ACTION_RESPONSE_BYTES} bytes`)
            .max(MAX_ACTION_RESPONSE_BYTES, `Cap must be at most ${MAX_ACTION_RESPONSE_BYTES} bytes`)
            .nullable(),
        isInitiallyExpanded: z.boolean(),
    })
    .superRefine((action, ctx) => {
        // the server takes the schema and ignores the sample object when both are set, so it rejects the pair
        if (action.parametersSampleObject.trim() && action.parametersSchema.trim()) {
            ctx.addIssue({
                code: "custom",
                message: "Provide a sample parameters object or a schema, not both",
                path: ["parametersSchema"],
            });
        }
    });

function isHttpUrl(value: string) {
    try {
        const { protocol } = new URL(value);
        return protocol === "http:" || protocol === "https:";
    } catch {
        return false;
    }
}

// What an empty field falls back to: ConversationHandler.DefaultMaxModelIterationsPerCall in RavenDB,
// and the token limits Quill's AgentConfigValidator fills in on save and before a test run.
export const DEFAULT_MAX_MODEL_ITERATIONS_PER_CALL = 16;
export const DEFAULT_MAX_TOKENS_BEFORE_SUMMARIZATION = 32 * 1024;
export const DEFAULT_MAX_TOKENS_AFTER_SUMMARIZATION = 4 * 1024;

const MAX_INT32 = 2_147_483_647;

const optionalTokenCountSchema = z
    .number()
    .int("Enter a whole number")
    .positive("Enter a number greater than 0")
    .nullable();

// Quill always summarizes by tokens (AgentConfigValidator fills the strategy in), so only its settings are editable.
const agentChatTrimmingSchema = z
    .object({
        maxTokensBeforeSummarization: optionalTokenCountSchema,
        maxTokensAfterSummarization: optionalTokenCountSchema,
        isHistoryEnabled: z.boolean(),
        hasHistoryExpiration: z.boolean(),
        historyExpirationInSec: z.number().nullable(),
        summarizationTaskBeginningPrompt: z.string(),
        summarizationTaskEndPrompt: z.string(),
        summaryPrefix: z.string(),
    })
    .superRefine((trimming, ctx) => {
        const before = trimming.maxTokensBeforeSummarization ?? DEFAULT_MAX_TOKENS_BEFORE_SUMMARIZATION;
        const after = trimming.maxTokensAfterSummarization ?? DEFAULT_MAX_TOKENS_AFTER_SUMMARIZATION;

        // A limit that is not a token count already has its own error, so comparing it would only add a second one
        if (isTokenCount(before) && isTokenCount(after) && after >= before) {
            ctx.addIssue({
                code: "custom",
                message: `Must be smaller than the max tokens before summarization (${before})`,
                path: ["maxTokensAfterSummarization"],
            });
        }

        if (!trimming.isHistoryEnabled || !trimming.hasHistoryExpiration) {
            return;
        }

        const expiration = trimming.historyExpirationInSec;

        if (expiration == null) {
            ctx.addIssue({
                code: "custom",
                message: "Enter how long to keep the history",
                path: ["historyExpirationInSec"],
            });
        } else if (expiration <= 0) {
            ctx.addIssue({
                code: "custom",
                message: "Enter a duration greater than 0",
                path: ["historyExpirationInSec"],
            });
        } else if (expiration > MAX_INT32) {
            ctx.addIssue({ code: "custom", message: "Enter a shorter duration", path: ["historyExpirationInSec"] });
        }
    });

function isTokenCount(value: number) {
    return Number.isInteger(value) && value > 0;
}

export type ExistingAgent = Pick<AgentSummaryResponse, "agentId" | "name">;

// Mirrors AiTaskIdentifierHelper.ValidateIdentifier, minus its blind spot: the server accepts a
// leading hyphen, which reads as a typo everywhere the identifier is shown.
const AGENT_IDENTIFIER_PATTERN = /^[a-z0-9]+(-[a-z0-9]+)*$/;

const FALLBACK_AGENT_IDENTIFIER = "agent";

const agentConfigurationFields = {
    name: z.string().trim().min(1, "Agent name is required"),
    systemPrompt: z.string().trim().min(1, "System prompt is required"),
    sampleObject: z.string(),
    outputSchema: z.string(),
    parameters: z.array(agentParameterSchema),
    queries: z.array(agentQueryToolSchema),
    actions: z.array(agentActionSchema),
    maxModelIterationsPerCall: z
        .number()
        .int("Enter a whole number")
        .min(0, "Enter 0 or more")
        .max(MAX_INT32, "Enter a smaller number")
        .nullable(),
    chatTrimming: agentChatTrimmingSchema,
};

/**
 * The working copy of the agent configuration edited in the review step. Seeded from an
 * AI suggestion (mode "ai") or left empty (mode "manual"); always the source the wizard
 * provisions from.
 *
 * `existingAgents` are the agents the app already has. The server updates an agent in place when
 * both its identifier and name match, and rejects an identifier clash with a 400. A duplicate name
 * alone it would accept, but two agents with one name are indistinguishable everywhere the app
 * lists them, so it is rejected here as well.
 */
export const createAgentConfigurationSchema = (existingAgents: ExistingAgent[] = []) =>
    z
        .object({
            ...agentConfigurationFields,
            identifier: z
                .string()
                .trim()
                .min(1, { error: "Identifier is required", abort: true })
                .regex(AGENT_IDENTIFIER_PATTERN, "Use lowercase letters (a-z), digits (0-9) and single hyphens"),
        })
        .superRefine((config, ctx) => {
            for (const conflict of findExistingAgentConflicts(config, existingAgents)) {
                ctx.addIssue({ code: "custom", message: conflict.message, path: [conflict.field] });
            }

            addAgentConfigurationIssues(config, ctx);
        });

// An agent's identifier is permanent
export const editAgentConfigurationSchema = z
    .object({ ...agentConfigurationFields, identifier: z.string() })
    .superRefine(addAgentConfigurationIssues);

// Mirrors AiTaskIdentifierHelper.GenerateIdentifier
export function toAgentIdentifier(name: string) {
    const identifier = name
        .normalize("NFD")
        .replace(/[^A-Za-z0-9]+/g, "-")
        .replace(/^-+|-+$/g, "")
        .toLowerCase();

    return identifier || FALLBACK_AGENT_IDENTIFIER;
}

type AgentConfigurationIssueInput = {
    sampleObject: string;
    outputSchema: string;
    parameters: { name: string }[];
    queries: { name: string }[];
    actions: { name: string }[];
};

function addAgentConfigurationIssues(config: AgentConfigurationIssueInput, ctx: z.RefinementCtx) {
    addDuplicateNameIssues(ctx, config.parameters, "parameters", "Parameter name must be unique");
    addDuplicateNameIssues(ctx, config.queries, "queries", "Tool name must be unique");
    addDuplicateNameIssues(ctx, config.actions, "actions", "Action name must be unique");
    addToolNameCollisionIssues(ctx, config.queries, config.actions);

    if (config.sampleObject.trim().length === 0 && config.outputSchema.trim().length === 0) {
        ctx.addIssue({
            code: "custom",
            message: "Either 'Sample response object' or 'Response JSON schema' must be provided",
            path: ["outputSchema"],
        });
    }
}

export type ExistingAgentConflict = { field: "name" | "identifier"; message: string };

export function findExistingAgentConflicts(
    config: { name: string; identifier: string },
    existingAgents: ExistingAgent[],
): ExistingAgentConflict[] {
    const conflicts: ExistingAgentConflict[] = [];
    const takenName = findExisting(existingAgents, (agent) => agent.name, config.name);

    if (takenName) {
        conflicts.push({ field: "name", message: `This app already has an agent named "${takenName}"` });
    }

    const takenIdentifier = findExisting(existingAgents, (agent) => agent.agentId, config.identifier);

    if (takenIdentifier) {
        conflicts.push({
            field: "identifier",
            message: `Another agent in this app already uses the identifier "${takenIdentifier}"`,
        });
    }

    return conflicts;
}

function findExisting(agents: ExistingAgent[], select: (agent: ExistingAgent) => string, candidate: string) {
    const key = candidate.trim().toLowerCase();

    return key
        ? agents
              .map(select)
              .find((value) => value.trim().toLowerCase() === key)
              ?.trim()
        : undefined;
}

// Queries and actions share one tool-name namespace on the server, so a name used by both
// is rejected there; flag it on the action instead of shipping the operator a 400.
function addToolNameCollisionIssues(ctx: z.RefinementCtx, queries: { name: string }[], actions: { name: string }[]) {
    const queryNames = new Set(queries.map((query) => query.name));

    actions.forEach((action, index) => {
        if (action.name && queryNames.has(action.name)) {
            ctx.addIssue({
                code: "custom",
                message: "A query tool already uses this name",
                path: ["actions", index, "name"],
            });
        }
    });
}

function addDuplicateNameIssues(ctx: z.RefinementCtx, items: { name: string }[], listKey: string, message: string) {
    const counts = new Map<string, number>();

    for (const item of items) {
        counts.set(item.name, (counts.get(item.name) ?? 0) + 1);
    }

    items.forEach((item, index) => {
        if (item.name && (counts.get(item.name) ?? 0) > 1) {
            ctx.addIssue({ code: "custom", message, path: [listKey, index, "name"] });
        }
    });
}

const connectionSchema = z.object({
    connectionStringName: z.string().min(1, "Select an AI provider connection string"),
});

// The wizard currently supports a single capability (AI Agent). The literal keeps the
// "Choose an AI Capability" step honest while leaving room for more capabilities later.
export const createAgentSchema = (existingAgents: ExistingAgent[] = []) =>
    z.object({
        capability: z.object({
            type: z.literal("agent"),
        }),
        connection: connectionSchema,
        review: createAgentConfigurationSchema(existingAgents),
    });

// The name of an existing agent is permanent and the edit form keeps it disabled, so editing needs
// no uniqueness check and no agent list to check against.
export const editAgentSchema = z.object({
    connection: connectionSchema,
    review: editAgentConfigurationSchema,
});

export type AgentFormData = z.infer<ReturnType<typeof createAgentSchema>>;
export type AgentConfigurationFormData = AgentFormData["review"];
export type AgentParameterFormData = AgentConfigurationFormData["parameters"][number];
export type AgentQueryToolFormData = AgentConfigurationFormData["queries"][number];
export type AgentActionFormData = AgentConfigurationFormData["actions"][number];
export type AgentChatTrimmingFormData = AgentConfigurationFormData["chatTrimming"];

// "plan" and "channels" have no form fields of their own: the planner keeps its plan on the server, and
// channels are created through their own API.
export type AgentStepId = keyof AgentFormData | "plan" | "channels";
