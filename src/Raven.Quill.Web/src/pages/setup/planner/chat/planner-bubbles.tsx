import type { ReactNode } from "react";
import { Text } from "@/components/typography";
import type { PlannerAnswersTurn } from "@/pages/setup/planner/session/planner-turns";

export function PlannerBubble({ children }: { children: ReactNode }) {
    return <div className="flex max-w-[85%] flex-col gap-2 self-end rounded-xl bg-muted px-3.5 py-2.5">{children}</div>;
}

export function PlannerTextBubble({ text }: { text: string }) {
    return (
        <PlannerBubble>
            <Text className="whitespace-pre-wrap">{text}</Text>
        </PlannerBubble>
    );
}

export function PlannerAnswersBubble({ turn }: { turn: PlannerAnswersTurn }) {
    return (
        <PlannerBubble>
            <Text variant="caption" as="span">
                Your answers
            </Text>
            <dl className="flex flex-col gap-2">
                {turn.answers.map(({ question, answer }, index) => (
                    <div key={index} className="flex flex-col">
                        <dt>
                            <Text variant="muted" as="span">
                                {question}
                            </Text>
                        </dt>
                        <dd>
                            <Text as="span">{answer}</Text>
                        </dd>
                    </div>
                ))}
            </dl>
        </PlannerBubble>
    );
}
