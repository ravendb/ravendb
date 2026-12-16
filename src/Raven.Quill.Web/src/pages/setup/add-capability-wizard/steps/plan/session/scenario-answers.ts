import { z } from "zod";
import type { ProposedScenario } from "@/api/generated/server-api";
import type {
    ScenarioAnswers,
    ScenarioDraft,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

export const SCENARIO_QUESTION_COUNT = 4;

const ANSWER_FIRST = "Answer the question first.";

/** The checks the server makes before it starts a build, so a refusal is rare. */
export function createScenarioAnswersSchema({
    planAgentNames,
    appAgentNames,
    isOwnScenario,
}: {
    planAgentNames: string[];
    appAgentNames: string[];
    isOwnScenario: boolean;
}) {
    const takenInPlan = toNameSet(planAgentNames);
    const takenInApp = toNameSet(appAgentNames);

    return z.object({
        name: z
            .string()
            .trim()
            .min(1, "Give the agent a name.")
            .refine((name) => !/[/|]/.test(name), "The name of an agent cannot contain '/' or '|'.")
            .refine((name) => !takenInPlan.has(name.toLowerCase()), "Another agent in this plan already has this name.")
            .refine((name) => !takenInApp.has(name.toLowerCase()), "The app already has an agent with this name."),
        description: isOwnScenario ? z.string().trim().min(1, "Describe the agent.") : z.string(),
        usedBy: z.string().trim().min(1, ANSWER_FIRST),
        actsAs: z
            .object({ kind: z.enum(["collection", "nobody", ""]), collection: z.string() })
            .refine(
                (actsAs) => actsAs.kind === "nobody" || (actsAs.kind === "collection" && actsAs.collection !== ""),
                "Pick a collection, or Nobody.",
            ),
        dataReach: z.string().trim().min(1, ANSWER_FIRST),
    });
}

function toNameSet(names: string[]): Set<string> {
    return new Set(names.map((name) => name.trim().toLowerCase()));
}

/** The fields of each question, in their order. */
export const SCENARIO_QUESTION_FIELDS = [
    ["name", "description"],
    ["usedBy"],
    ["actsAs"],
    ["dataReach"],
] as const satisfies readonly (readonly (keyof ScenarioAnswers)[])[];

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
        confirmedCount: SCENARIO_QUESTION_COUNT,
    };
}

export function toProposedScenario(answers: ScenarioAnswers, suggested: ProposedScenario | null): ProposedScenario {
    return {
        title: suggested?.title ?? answers.name.trim(),
        description: answers.description.trim() || null,
        usedBy: answers.usedBy.trim(),
        exampleQuestions: suggested?.exampleQuestions ?? [],
        collections: suggested?.collections ?? [],
        actsAs: answers.actsAs.kind === "collection" ? answers.actsAs.collection : null,
        dataReach: answers.dataReach.trim(),
    };
}
