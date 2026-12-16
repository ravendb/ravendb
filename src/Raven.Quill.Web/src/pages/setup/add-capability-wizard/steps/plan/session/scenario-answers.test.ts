import { describe, expect, it } from "vitest";
import {
    createScenarioAnswersSchema,
    createScenarioDraft,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";

function validateName(name: string) {
    const schema = createScenarioAnswersSchema({
        planAgentNames: ["Order status"],
        appAgentNames: ["Sales assistant"],
        isOwnScenario: false,
    });
    const answers = {
        ...createScenarioDraft(null).answers,
        name,
        usedBy: "Customers",
        actsAs: { kind: "nobody" as const, collection: "" },
        dataReach: "Only the catalog.",
    };

    return schema.safeParse(answers).error?.issues.map((issue) => issue.message) ?? [];
}

describe("createScenarioAnswersSchema", () => {
    it("refuses the name of an agent the app already has, in any case", () => {
        expect(validateName("sales ASSISTANT")).toEqual(["The app already has an agent with this name."]);
    });

    it("refuses the name of another agent in the plan", () => {
        expect(validateName("Order status")).toEqual(["Another agent in this plan already has this name."]);
    });

    it("accepts a new name", () => {
        expect(validateName("Product questions")).toEqual([]);
    });
});
