import type { PlannerAnswersTurn } from "@/pages/setup/planner/session/planner-turns";

/**
 * The answers as the next turn. The question goes along with each answer because the agent reads this
 * as a fresh message, and "Link" on its own does not say what it answers.
 */
export function composeAnswersPrompt({ answers }: Pick<PlannerAnswersTurn, "answers">): string {
    const lines = answers.map(({ question, answer }, index) => `${index + 1}. ${question}\n   ${answer}`);

    return ["Answers to your open questions:", ...lines].join("\n");
}

export function composeContinuePrompt(): string {
    return "Your last turn failed before it finished. Carry on from where it stopped.";
}
