import { useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from "react";
import { Text } from "@/components/typography";
import { PlannerQuestions, PlannerQuestionsReminder } from "@/pages/setup/planner/chat/planner-questions";
import type { PlannerAnswer, PlannerQuestion } from "@/pages/setup/planner/session/planner-turns";

/** The agent's open questions take the composer's place, until the operator closes them to write instead. */
export function PlannerChatBottom({
    composerRef,
    composer,
    questions,
    latestReplyId,
    asker,
    canAnswer,
    unsavedNote,
    questionsFootnote,
    onAnswer,
}: {
    composerRef: RefObject<HTMLTextAreaElement | null>;
    composer: ReactNode;
    questions: PlannerQuestion[];
    latestReplyId: string | null;
    asker: string;
    canAnswer: boolean;
    /** Why the answers cannot be sent yet, when it is the operator's unsaved changes. */
    unsavedNote: string | null;
    questionsFootnote?: string;
    onAnswer: (answers: PlannerAnswer[]) => void;
}) {
    const [closedQuestionsReplyId, setClosedQuestionsReplyId] = useState<string | null>(null);
    const questionsRef = useRef<HTMLElement>(null);
    const hasPendingQuestions = questions.length > 0;
    const isShowingQuestions = hasPendingQuestions && closedQuestionsReplyId !== latestReplyId;
    const wasShowingQuestionsRef = useRef(isShowingQuestions);

    // When the two trade places, the element that had focus is gone; focus follows to whatever replaced it.
    useLayoutEffect(() => {
        if (wasShowingQuestionsRef.current === isShowingQuestions) {
            return;
        }

        wasShowingQuestionsRef.current = isShowingQuestions;

        if (document.activeElement === document.body) {
            (isShowingQuestions ? questionsRef.current : composerRef.current)?.focus();
        }
    }, [isShowingQuestions, composerRef]);

    if (isShowingQuestions) {
        return (
            <>
                {unsavedNote && <Text variant="caption">{unsavedNote}</Text>}
                <PlannerQuestions
                    key={latestReplyId}
                    ref={questionsRef}
                    asker={asker}
                    questions={questions}
                    canAnswer={canAnswer}
                    footnote={questionsFootnote}
                    onSend={onAnswer}
                    onClose={() => setClosedQuestionsReplyId(latestReplyId)}
                />
            </>
        );
    }

    return (
        <>
            {hasPendingQuestions && (
                <PlannerQuestionsReminder
                    asker={asker}
                    questionCount={questions.length}
                    onOpen={() => setClosedQuestionsReplyId(null)}
                />
            )}
            {composer}
        </>
    );
}
