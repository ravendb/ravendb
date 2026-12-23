import { z } from "zod";
import type { ProposedScenario } from "@/api/generated/server-api";
import type {
    DataRule,
    ScenarioAnswers,
    ScenarioDraft,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

const ANSWER_FIRST = "Answer the question first.";

/** The name the server refused to build an agent under, and why. */
export type NameRefusal = { name: string; reason: string };

/** The server compares names without case. */
export function isRefusedName(name: string, refusal: NameRefusal | null): boolean {
    return refusal !== null && name.trim().toLowerCase() === refusal.name.trim().toLowerCase();
}

/**
 * The checks against the plan that the server makes before it starts a build. Only the server checks the app's agents,
 * so a name it refused stays refused here.
 */
export function createScenarioAnswersSchema({
    planAgentNames,
    isOwnScenario,
    refusal,
}: {
    planAgentNames: string[];
    isOwnScenario: boolean;
    refusal: NameRefusal | null;
}) {
    const takenInPlan = new Set(planAgentNames.map((name) => name.trim().toLowerCase()));

    return z.object({
        name: z
            .string()
            .trim()
            .min(1, "Give the agent a name.")
            .refine((name) => !/[/|]/.test(name), "The name of an agent cannot contain '/' or '|'.")
            .refine((name) => !takenInPlan.has(name.toLowerCase()), "Another agent in this plan already has this name.")
            .refine((name) => !isRefusedName(name, refusal), refusal?.reason),
        description: isOwnScenario ? z.string().trim().min(1, "Describe the agent.") : z.string(),
        usedBy: z.string().trim().min(1, ANSWER_FIRST),
        actsAs: z
            .object({ kind: z.enum(["collection", "nobody", ""]), collection: z.string() })
            .refine(
                (actsAs) => actsAs.kind === "nobody" || (actsAs.kind === "collection" && actsAs.collection !== ""),
                "Pick a collection, or choose No particular person.",
            ),
        dataReach: z.string().trim().min(1, ANSWER_FIRST),
    });
}

/** The field each question asks for, in their order. */
export const SCENARIO_QUESTION_FIELDS = [
    "name",
    "description",
    "usedBy",
    "actsAs",
    "dataReach",
] as const satisfies readonly (keyof ScenarioAnswers)[];

export const SCENARIO_QUESTION_TITLES: Record<keyof ScenarioAnswers, string> = {
    name: "Agent name",
    description: "Agent description",
    usedBy: "Who uses the agent?",
    actsAs: "As whom does it act?",
    dataReach: "Which data may it reach, and what must it never show or do?",
};

export const DATA_RULE_STEP = SCENARIO_QUESTION_FIELDS.indexOf("dataReach");

/** A suggested scenario comes with its answers filled in and confirmed; the operator's own starts empty. */
export function createScenarioDraft(scenario: ProposedScenario | null): ScenarioDraft {
    if (!scenario) {
        return {
            answers: {
                name: "",
                description: "",
                usedBy: "",
                actsAs: { kind: "", collection: "" },
                dataReach: "",
            },
            confirmedCount: 0,
            acceptedRule: null,
        };
    }

    return {
        answers: {
            name: scenario.title ?? "",
            description: scenario.description ?? "",
            usedBy: scenario.usedBy ?? "",
            actsAs: scenario.actsAs
                ? { kind: "collection", collection: scenario.actsAs }
                : { kind: "nobody", collection: "" },
            dataReach: scenario.dataReach ?? "",
        },
        confirmedCount: DATA_RULE_STEP,
        acceptedRule: null,
    };
}

export function toDataRule({ actsAs, dataReach }: ScenarioAnswers): DataRule {
    return { actsAs: actsAs.kind === "collection" ? actsAs.collection : null, dataReach: dataReach.trim() };
}

/** The operator accepts the rule for the person the agent acts as, so changing either asks for it again. */
export function isDataRuleAccepted(answers: ScenarioAnswers, acceptedRule: DataRule | null): boolean {
    const { actsAs, dataReach } = toDataRule(answers);

    return acceptedRule !== null && acceptedRule.actsAs === actsAs && acceptedRule.dataReach === dataReach;
}

export function toProposedScenario(answers: ScenarioAnswers, suggested: ProposedScenario | null): ProposedScenario {
    return {
        title: suggested?.title ?? answers.name.trim(),
        description: answers.description.trim() || null,
        usedBy: answers.usedBy.trim(),
        exampleQuestions: suggested?.exampleQuestions ?? [],
        collections: suggested?.collections ?? [],
        ...toDataRule(answers),
    };
}

/** A suggested scenario as the operator answered it, so the plan shows the name they gave it before it is built. */
export function toAnsweredScenario(scenario: ProposedScenario, draft: ScenarioDraft | undefined): ProposedScenario {
    if (!draft) {
        return scenario;
    }

    return { ...toProposedScenario(draft.answers, scenario), title: draft.answers.name.trim() || scenario.title };
}
