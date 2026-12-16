import { describe, expect, it } from "vitest";
import type { AiAgentConfiguration } from "@/api/generated/server-api";
import {
    describeNotSaved,
    getToolSource,
    isAgentBuilt,
    isToolScoped,
    readsRelatedDocuments,
    selectAgentsWithoutWebhooks,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import type { AgentPlanEntry } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

function entry(name: string, config: AiAgentConfiguration): AgentPlanEntry {
    return { name, scenario: null, config, errors: [], version: 1 };
}

const tool = (query: string) => ({ name: "Find", query });

describe("isToolScoped", () => {
    it("does not take a longer parameter for the scope", () => {
        expect(isToolScoped(["id"], "from Orders where Company = $idx")).toBe(false);
    });

    it("finds the scope parameter as a whole name", () => {
        expect(isToolScoped(["id"], "from Orders where Company = $id and Total > $min")).toBe(true);
    });

    it("finds the scope parameter in a where clause that a select follows", () => {
        expect(isToolScoped(["id"], "from Orders where Company = $id select Total")).toBe(true);
    });

    it("is public when the scope parameter does not filter", () => {
        expect(isToolScoped(["id"], "from Orders as o select { Total: o.Total, Customer: $id }")).toBe(false);
        expect(isToolScoped(["id"], "from Orders where Total > 10 select { Customer: $id }")).toBe(false);
    });

    it("is public when the agent acts as nobody", () => {
        expect(isToolScoped([], "from Products")).toBe(false);
    });
});

describe("getToolSource", () => {
    it("reads a collection", () => {
        expect(getToolSource(tool("from Orders as o where o.Company = $id"))).toEqual({
            kind: "collection",
            name: "Orders",
        });
    });

    it("reads an index", () => {
        expect(getToolSource(tool("from index 'Orders/ByCompany' where Company = $id"))).toEqual({
            kind: "index",
            name: "Orders/ByCompany",
        });
    });
});

describe("readsRelatedDocuments", () => {
    it("sees a load clause and the load function", () => {
        expect(readsRelatedDocuments(tool("from Orders as o load o.Company as c select c.Name"))).toBe(true);
        expect(readsRelatedDocuments(tool("from Orders as o select { Company: load(o.Company) }"))).toBe(true);
    });

    it("sees no related documents in a plain query", () => {
        expect(readsRelatedDocuments(tool("from Orders where Company = $id"))).toBe(false);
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
