import { describe, expect, it } from "vitest";
import type { AiAgentConfiguration } from "@/api/generated/server-api";
import {
    buildAgentConfigurationPayload,
    emptyAgentConfiguration,
    suggestionToAgentConfiguration,
} from "@/pages/setup/add-capability-wizard/agent-config-form";
import type { AgentConfigurationFormData } from "@/pages/setup/add-capability-wizard/capability-wizard-validation";

function toPayload(review: AgentConfigurationFormData) {
    return buildAgentConfigurationPayload({ connection: { connectionStringName: "openai-chat" }, review });
}

describe("agent settings mapping", () => {
    it("sends stored settings back unchanged", () => {
        const settings: Pick<AiAgentConfiguration, "maxModelIterationsPerCall" | "chatTrimming"> = {
            maxModelIterationsPerCall: 0,
            chatTrimming: {
                tokens: {
                    maxTokensBeforeSummarization: 20000,
                    maxTokensAfterSummarization: 2000,
                    summarizationTaskBeginningPrompt: "Summarize.",
                    summarizationTaskEndPrompt: "Now write it.",
                    resultPrefix: "Summary: ",
                },
                history: { historyExpirationInSec: 3600 },
            },
        };

        const payload = toPayload(suggestionToAgentConfiguration({ name: "Support", ...settings }));

        expect(payload).toMatchObject(settings);
    });

    it("leaves the defaults to the server when nothing is set", () => {
        const payload = toPayload(emptyAgentConfiguration());

        expect(payload.maxModelIterationsPerCall).toBeNull();
        expect(payload.chatTrimming).toEqual({
            tokens: {
                maxTokensBeforeSummarization: null,
                maxTokensAfterSummarization: null,
                summarizationTaskBeginningPrompt: null,
                summarizationTaskEndPrompt: null,
                resultPrefix: null,
            },
            history: undefined,
        });
    });

    it("keeps history without an expiration when the expiration is turned off", () => {
        const review = emptyAgentConfiguration();
        review.chatTrimming = {
            ...review.chatTrimming,
            isHistoryEnabled: true,
            hasHistoryExpiration: false,
            historyExpirationInSec: 60,
        };

        expect(toPayload(review).chatTrimming?.history).toEqual({ historyExpirationInSec: null });
    });
});

describe("strict mode mapping", () => {
    it("sends strict mode only for a written schema", () => {
        const review = suggestionToAgentConfiguration({
            name: "Support",
            queries: [
                { name: "generated", query: "from Orders", parametersSampleObject: "{}", strict: true },
                { name: "written", query: "from Orders", parametersSchema: '{"type":"object"}', strict: true },
                { name: "loose", query: "from Orders", parametersSchema: '{"type":"object"}', strict: false },
            ],
        });

        expect(review.queries.map((query) => query.isStrict)).toEqual([true, true, false]);
        expect(toPayload(review).queries?.map((query) => query.strict)).toEqual([false, true, false]);
    });
});
