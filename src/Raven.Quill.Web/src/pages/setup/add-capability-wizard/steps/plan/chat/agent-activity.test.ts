import { describe, expect, it } from "vitest";
import {
    getAgentActivityRows,
    getLateErrors,
} from "@/pages/setup/add-capability-wizard/steps/plan/chat/agent-activity";

describe("getAgentActivityRows", () => {
    it("keeps the instructions apart from a failed tool without a name", () => {
        const rows = getAgentActivityRows([
            { type: "instructions" },
            { type: "rejected", tool: null, error: "The query does not parse." },
        ]);

        expect(rows.map((row) => row.type)).toEqual(["instructions", "rejected"]);
    });

    it("keeps a tool named like the instructions row apart from it", () => {
        const rows = getAgentActivityRows([
            { type: "instructions" },
            { type: "tool", tool: "instructions", outcome: "registered" },
        ]);

        expect(rows).toHaveLength(2);
    });
});

describe("getLateErrors", () => {
    it("lists the errors that came after the planner finished", () => {
        expect(
            getLateErrors([{ type: "instructions" }, { type: "lateError", message: "The connection was reset." }]),
        ).toEqual(["The connection was reset."]);
    });
});
