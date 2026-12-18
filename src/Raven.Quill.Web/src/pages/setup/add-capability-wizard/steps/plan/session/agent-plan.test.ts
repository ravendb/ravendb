import { describe, expect, it } from "vitest";
import type { AiAgentConfiguration } from "@/api/generated/server-api";
import {
    describeNotSaved,
    describeToolScope,
    isAgentBuilt,
    selectAgentsWithoutWebhooks,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

function entry(name: string, config: AiAgentConfiguration): AgentPlanEntry {
    return { name, scenario: null, config, errors: [], version: 1 };
}

const tool = (query: string) => ({ name: "Find", query });

describe("describeToolScope", () => {
    const actsAsCustomer = (...scopeParameters: string[]) => ({ actsAs: "Customers", scopeParameters });

    it("says which scope parameter the query uses, wherever the query uses it", () => {
        expect(
            describeToolScope(actsAsCustomer("clientId"), "from Orders where Status == 'Open' or Company == $clientId"),
        ).toEqual(expect.objectContaining({ isUnscoped: false, label: "Uses $clientId" }));
    });

    it("names every scope parameter the query uses", () => {
        expect(
            describeToolScope(
                actsAsCustomer("customerId", "tenantId"),
                "from Orders where Customer == $customerId and Tenant == $tenantId",
            ),
        ).toEqual({
            isUnscoped: false,
            label: "Uses $customerId, $tenantId",
            description:
                "The query uses $customerId and $tenantId, which your backend passes and the model cannot change. Read the query to see how.",
        });
    });

    it("names the first of many scope parameters the query uses and counts the rest", () => {
        expect(
            describeToolScope(
                actsAsCustomer("a", "b", "c", "d", "e"),
                "from Orders where B == $b and D == $d and E == $e",
            ),
        ).toEqual(
            expect.objectContaining({
                label: "Uses $b +2",
                description:
                    "The query uses $b, $d and $e, which your backend passes and the model cannot change. Read the query to see how.",
            }),
        );
    });

    it("does not take a longer parameter for the scope parameter", () => {
        expect(describeToolScope(actsAsCustomer("id"), "from Orders where Company == $idx")).toEqual(
            expect.objectContaining({ isUnscoped: true, label: "Unscoped" }),
        );
    });

    it("names every scope parameter the query does not use", () => {
        expect(describeToolScope(actsAsCustomer("clientId", "employeeId"), "from Products")?.description).toBe(
            "The query does not use $clientId or $employeeId. It returns the same data to every user of the agent.",
        );
    });

    it("is unscoped when the agent acts as someone but has no scope parameter", () => {
        expect(describeToolScope(actsAsCustomer(), "from Orders where Company == $clientId")).toEqual(
            expect.objectContaining({ isUnscoped: true, label: "Unscoped" }),
        );
    });

    it("gives no scope to a tool of an agent that acts as no particular person", () => {
        expect(describeToolScope({ actsAs: null, scopeParameters: [] }, "from Products")).toBeNull();
    });
});

describe("isAgentBuilt", () => {
    it("needs instructions, as Save agents skips an agent without them", () => {
        expect(isAgentBuilt(entry("Orders", { queries: [tool("from Orders")] }))).toBe(false);
        expect(isAgentBuilt(entry("Orders", { systemPrompt: "Answer questions about orders." }))).toBe(true);
    });
});

describe("selectAgentsWithoutWebhooks", () => {
    const withAction = entry("Orders", {
        systemPrompt: "Answer questions about orders.",
        actions: [{ name: "CancelOrder" }],
    });

    it("names a built agent whose action has no webhook", () => {
        expect(selectAgentsWithoutWebhooks({ entries: { Orders: withAction }, actionBindings: {} })).toEqual([
            "Orders",
        ]);
    });

    it("matches the webhooks to the actions without case", () => {
        const actionBindings = { Orders: { cancelorder: { url: "https://example.com/cancel" } } };

        expect(selectAgentsWithoutWebhooks({ entries: { Orders: withAction }, actionBindings })).toEqual([]);
    });
});

describe("describeNotSaved", () => {
    it("joins every reason the server gave", () => {
        expect(
            describeNotSaved({
                agent: "Orders",
                status: "Failed",
                error: "The agent is not valid.",
                errors: ["action 'CancelOrder' has no binding"],
            }),
        ).toBe("The agent is not valid. action 'CancelOrder' has no binding");
    });
});
