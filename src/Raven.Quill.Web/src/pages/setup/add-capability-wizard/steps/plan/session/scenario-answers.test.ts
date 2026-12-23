import { describe, expect, it } from "vitest";
import {
    createScenarioAnswersSchema,
    createScenarioDraft,
    isDataRuleAccepted,
    toDataRule,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";

function validateName(name: string) {
    const schema = createScenarioAnswersSchema({
        planAgentNames: ["Order status"],
        isOwnScenario: false,
        refusal: { name: "Sales assistant", reason: "the app already has an agent named 'Sales assistant'" },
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
    it("refuses the name of another agent in the plan, in any case", () => {
        expect(validateName("order STATUS")).toEqual(["Another agent in this plan already has this name."]);
    });

    it("refuses again a name the server refused, in any case", () => {
        expect(validateName(" sales ASSISTANT ")).toEqual(["the app already has an agent named 'Sales assistant'"]);
    });

    it("accepts a new name", () => {
        expect(validateName("Product questions")).toEqual([]);
    });
});

describe("isDataRuleAccepted", () => {
    const answers = {
        ...createScenarioDraft(null).answers,
        actsAs: { kind: "collection" as const, collection: "Customers" },
        dataReach: "Only their own orders.",
    };

    it("starts not accepted, for a suggested scenario too", () => {
        const draft = createScenarioDraft({ title: "Orders", exampleQuestions: [], collections: [] });

        expect(isDataRuleAccepted(draft.answers, draft.acceptedRule)).toBe(false);
    });

    it("stays accepted while the rule and the person it is about stay the same", () => {
        const renamed = { ...answers, name: "Order tracker", dataReach: " Only their own orders. " };

        expect(isDataRuleAccepted(renamed, toDataRule(answers))).toBe(true);
    });

    it("is no longer accepted once the rule changes", () => {
        expect(isDataRuleAccepted({ ...answers, dataReach: "All orders." }, toDataRule(answers))).toBe(false);
    });

    it.each([
        { kind: "collection" as const, collection: "Employees" },
        { kind: "nobody" as const, collection: "Customers" },
    ])("is no longer accepted once the agent acts as someone else: $kind $collection", (actsAs) => {
        expect(isDataRuleAccepted({ ...answers, actsAs }, toDataRule(answers))).toBe(false);
    });
});
