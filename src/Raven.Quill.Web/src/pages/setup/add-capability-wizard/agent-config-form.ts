import type {
    AiAgentConfiguration,
    AiAgentHistoryConfiguration,
    AiAgentParameter,
    AiAgentToolAction,
    AiAgentToolQuery,
    WebhookBinding,
} from "@/api/generated/server-api";
import {
    toAgentIdentifier,
    type AgentActionFormData,
    type AgentChatTrimmingFormData,
    type AgentConfigurationFormData,
    type AgentFormData,
    type AgentParameterFormData,
    type AgentQueryToolFormData,
} from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

// Mapping between the wizard's editable agent configuration (form values) and the
// AiAgentConfiguration the server API speaks. Mirrors Studio's editAiAgentUtils.

// The app's chat UI only understands a single "reply" string response, so the response
// shape editor is hidden for now and every agent uses this fixed sample object.
export const AGENT_SAMPLE_OBJECT = '{"reply":""}';

export function emptyAgentConfiguration(): AgentConfigurationFormData {
    return {
        name: "",
        identifier: "",
        systemPrompt: "",
        sampleObject: AGENT_SAMPLE_OBJECT,
        outputSchema: "",
        parameters: [],
        queries: [],
        actions: [],
        maxModelIterationsPerCall: null,
        chatTrimming: toFormChatTrimming(undefined),
    };
}

export function emptyAgentParameter(): AgentParameterFormData {
    return {
        name: "",
        type: "Default",
        description: "",
        policy: "Default",
        isSendToModel: true,
        isInitiallyExpanded: true,
    };
}

export function emptyAgentQueryTool(): AgentQueryToolFormData {
    return {
        name: "",
        description: "",
        query: "",
        parametersSampleObject: "",
        parametersSchema: "",
        isStrict: true,
        allowModelQueries: "Default",
        addToInitialContext: "Default",
        isInitiallyExpanded: true,
    };
}

export function emptyAgentAction(): AgentActionFormData {
    return {
        name: "",
        description: "",
        parametersSampleObject: "",
        parametersSchema: "",
        isStrict: true,
        url: "",
        secret: "",
        maxResponseSize: null,
        isInitiallyExpanded: true,
    };
}

function toFormParameter(parameter: AiAgentParameter): AgentParameterFormData {
    return {
        name: parameter.name ?? "",
        type: parameter.type ?? "Default",
        description: parameter.description ?? "",
        policy: parameter.policy === "ForbidModelGeneration" ? "ForbidModelGeneration" : "Default",
        isSendToModel: parameter.sendToModel ?? true,
        isInitiallyExpanded: false,
    };
}

function toTriState(value: boolean | null | undefined): AgentQueryToolFormData["allowModelQueries"] {
    if (value === true) {
        return "True";
    }
    if (value === false) {
        return "False";
    }
    return "Default";
}

function toOptionalBoolean(choice: AgentQueryToolFormData["allowModelQueries"]): boolean | null {
    if (choice === "True") {
        return true;
    }
    if (choice === "False") {
        return false;
    }
    return null;
}

// RavenDB always sends a schema generated from the sample object in strict mode, so the switch starts on for it
// and the stored flag matters only for a written schema.
function toFormIsStrict(parametersSchema: string | null | undefined, strict: boolean | undefined): boolean {
    return !parametersSchema?.trim() || (strict ?? false);
}

function toFormQueryTool(query: AiAgentToolQuery): AgentQueryToolFormData {
    return {
        name: query.name ?? "",
        description: query.description ?? "",
        query: query.query ?? "",
        parametersSampleObject: query.parametersSampleObject ?? "",
        parametersSchema: query.parametersSchema ?? "",
        isStrict: toFormIsStrict(query.parametersSchema, query.strict),
        allowModelQueries: toTriState(query.options?.allowModelQueries),
        addToInitialContext: toTriState(query.options?.addToInitialContext),
        isInitiallyExpanded: false,
    };
}

function toFormAction(action: AiAgentToolAction, binding: WebhookBinding | undefined): AgentActionFormData {
    return {
        name: action.name ?? "",
        description: action.description ?? "",
        parametersSampleObject: action.parametersSampleObject ?? "",
        parametersSchema: action.parametersSchema ?? "",
        isStrict: toFormIsStrict(action.parametersSchema, action.strict),
        url: binding?.url ?? "",
        secret: binding?.secret ?? "",
        maxResponseSize: binding?.maxResponseSize ?? null,
        isInitiallyExpanded: false,
    };
}

function toFormChatTrimming(chatTrimming: AiAgentConfiguration["chatTrimming"]): AgentChatTrimmingFormData {
    const tokens = chatTrimming?.tokens;
    const history = chatTrimming?.history;

    return {
        maxTokensBeforeSummarization: tokens?.maxTokensBeforeSummarization ?? null,
        maxTokensAfterSummarization: tokens?.maxTokensAfterSummarization ?? null,
        isHistoryEnabled: history != null,
        hasHistoryExpiration: history?.historyExpirationInSec != null,
        historyExpirationInSec: history?.historyExpirationInSec ?? null,
        summarizationTaskBeginningPrompt: tokens?.summarizationTaskBeginningPrompt ?? "",
        summarizationTaskEndPrompt: tokens?.summarizationTaskEndPrompt ?? "",
        summaryPrefix: tokens?.resultPrefix ?? "",
    };
}

function buildChatTrimmingPayload(trimming: AgentChatTrimmingFormData): AiAgentConfiguration["chatTrimming"] {
    return {
        tokens: {
            maxTokensBeforeSummarization: trimming.maxTokensBeforeSummarization,
            maxTokensAfterSummarization: trimming.maxTokensAfterSummarization,
            // RavenDB fills an empty prompt from its configuration when the agent is saved
            summarizationTaskBeginningPrompt: toNullWhenBlank(trimming.summarizationTaskBeginningPrompt),
            summarizationTaskEndPrompt: toNullWhenBlank(trimming.summarizationTaskEndPrompt),
            resultPrefix: toNullWhenBlank(trimming.summaryPrefix),
        },
        history: buildHistoryPayload(trimming),
    };
}

function buildHistoryPayload(trimming: AgentChatTrimmingFormData): AiAgentHistoryConfiguration | undefined {
    if (!trimming.isHistoryEnabled) {
        return undefined;
    }

    if (!trimming.hasHistoryExpiration) {
        return { historyExpirationInSec: null };
    }

    return { historyExpirationInSec: trimming.historyExpirationInSec };
}

function toNullWhenBlank(text: string): string | null {
    return text.trim() ? text : null;
}

// Actions are mapped only when their bindings come with them, which is the case for a stored agent
// (agents.get returns both) but never for an AI suggestion. A suggested action has no webhook, so
// seeding it would put a row with an empty URL in front of an operator who never asked for one.
export function suggestionToAgentConfiguration(
    suggestion: AiAgentConfiguration,
    actionBindings?: Record<string, WebhookBinding>,
): AgentConfigurationFormData {
    // action names are matched without case everywhere on the server, so match the sidecar's keys the same way
    const bindingsByName = new Map(
        Object.entries(actionBindings ?? {}).map(([name, binding]) => [name.toLowerCase(), binding]),
    );

    return {
        name: suggestion.name ?? "",
        identifier: suggestion.identifier ?? toAgentIdentifier(suggestion.name ?? ""),
        systemPrompt: suggestion.systemPrompt ?? "",
        // The response shape is not editable while the editor is hidden, so any suggested or
        // stored shape is replaced with the fixed one.
        sampleObject: AGENT_SAMPLE_OBJECT,
        outputSchema: "",
        parameters: (suggestion.parameters ?? []).map(toFormParameter),
        queries: (suggestion.queries ?? []).map(toFormQueryTool),
        actions: actionBindings
            ? (suggestion.actions ?? []).map((action) =>
                  toFormAction(action, bindingsByName.get((action.name ?? "").toLowerCase())),
              )
            : [],
        maxModelIterationsPerCall: suggestion.maxModelIterationsPerCall ?? null,
        chatTrimming: toFormChatTrimming(suggestion.chatTrimming),
    };
}

// Builds the editable part of the provision payload from form values. Sub-agents stay
// empty: the provision endpoint rejects them in this preview.
export function buildAgentConfigurationPayload(
    values: Pick<AgentFormData, "connection" | "review">,
): AiAgentConfiguration {
    const config = values.review;

    return {
        name: config.name.trim(),
        identifier: config.identifier.trim(),
        connectionStringName: values.connection.connectionStringName,
        systemPrompt: config.systemPrompt.trim(),
        sampleObject: config.sampleObject.trim() || null,
        outputSchema: config.outputSchema.trim() || null,
        parameters: config.parameters.map((parameter) => ({
            name: parameter.name.trim(),
            type: parameter.type,
            description: parameter.description.trim() || null,
            policy: parameter.policy,
            sendToModel: parameter.isSendToModel,
        })),
        queries: config.queries.map((tool) => {
            const allowModelQueries = toOptionalBoolean(tool.allowModelQueries);
            const addToInitialContext = toOptionalBoolean(tool.addToInitialContext);
            const parametersSampleObject = tool.parametersSampleObject.trim();
            const parametersSchema = tool.parametersSchema.trim();

            return {
                name: tool.name.trim(),
                description: tool.description.trim(),
                query: tool.query.trim(),
                // RavenDB requires a schema or a sample object per tool; "{}" means
                // "no parameters" (same default the suggest endpoint uses).
                parametersSampleObject: parametersSampleObject || (parametersSchema ? null : "{}"),
                parametersSchema: parametersSchema || null,
                strict: Boolean(parametersSchema) && tool.isStrict,
                options:
                    allowModelQueries === null && addToInitialContext === null
                        ? undefined
                        : { allowModelQueries, addToInitialContext },
            };
        }),
        actions: config.actions.map((action) => {
            const parametersSampleObject = action.parametersSampleObject.trim();
            const parametersSchema = action.parametersSchema.trim();

            return {
                name: action.name.trim(),
                description: action.description.trim(),
                // same rule as the query tools above: "{}" stands for "no parameters"
                parametersSampleObject: parametersSampleObject || (parametersSchema ? null : "{}"),
                parametersSchema: parametersSchema || null,
                strict: Boolean(parametersSchema) && action.isStrict,
            };
        }),
        maxModelIterationsPerCall: config.maxModelIterationsPerCall,
        chatTrimming: buildChatTrimmingPayload(config.chatTrimming),
        subAgents: [],
        disabled: false,
    };
}

// The other half of every action row. Keyed by action name, which is what the server matches
// bindings on, so the 1:1 mapping it validates holds by construction.
export function buildActionBindings(values: Pick<AgentFormData, "review">): Record<string, WebhookBinding> {
    return Object.fromEntries(
        values.review.actions.map((action) => [
            action.name.trim(),
            {
                url: action.url.trim(),
                secret: action.secret.trim() || null,
                maxResponseSize: action.maxResponseSize,
            },
        ]),
    );
}
