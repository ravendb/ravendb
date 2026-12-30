import { Button } from "@/components/shadcn/ui/button";
import { Text } from "@/components/typography";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { getSuggestedReplies, getTurnOutcomes } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-activity";
import { PlannerMentionChip } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-mention-chip";
import { PlannerReply } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-reply";
import { PlannerAnswersBubble, PlannerBubble } from "@/pages/setup/planner/chat/planner-bubbles";
import { PlannerTranscriptScroller } from "@/pages/setup/planner/chat/planner-transcript-scroller";
import { useCanSendMessage } from "@/pages/setup/add-app-wizard/steps/map/planner-workspace-context";
import type { Plan } from "@/pages/setup/add-app-wizard/steps/map/session/planner-plan";
import { selectChat } from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";
import { usePlannerSession } from "@/pages/setup/add-app-wizard/steps/map/session/use-planner-session";
import type {
    PlannerChatId,
    PlannerPrompt,
    PlannerPromptTurn,
} from "@/pages/setup/add-app-wizard/steps/map/session/planner-types";
import { getLatestReply } from "@/pages/setup/planner/session/planner-turns";

export function PlannerTranscript({ chatId, plan }: { chatId: PlannerChatId; plan: Plan }) {
    const turns = useSetupWizardStore((state) => selectChat(state, chatId).turns);
    const hasProposal = useSetupWizardStore((state) => state.plannerProposal !== null);
    const latestReplyId = getLatestReply(turns)?.id;

    return (
        <PlannerTranscriptScroller latestReplyId={latestReplyId}>
            {turns.length === 0 && (hasProposal || chatId !== null) && (
                <Text variant="muted" className="rounded-md border border-dashed px-2.5 py-2">
                    {chatId === null
                        ? "The conversation from before is not shown here. The plan is up to date, and the planner remembers what was said."
                        : "This area's conversation from before is not shown here. Its collections are up to date."}
                </Text>
            )}
            {turns.map((turn) => {
                switch (turn.kind) {
                    case "prompt":
                        return <PromptBubble key={turn.id} turn={turn} />;
                    case "answers":
                        return <PlannerAnswersBubble key={turn.id} turn={turn} />;
                    case "planner":
                        return (
                            <PlannerReply
                                key={turn.id}
                                chatId={chatId}
                                turn={turn}
                                isLatest={turn.id === latestReplyId}
                                plan={plan}
                            />
                        );
                }
            })}
            {chatId !== null && <SuggestedReplies chatId={chatId} plan={plan} />}
        </PlannerTranscriptScroller>
    );
}

function SuggestedReplies({ chatId, plan }: { chatId: string; plan: Plan }) {
    const session = usePlannerSession();
    const canSendMessage = useCanSendMessage();
    const latestReply = useSetupWizardStore((state) => getLatestReply(selectChat(state, chatId).turns));

    if (latestReply?.status !== "done") {
        return null;
    }

    const collections = plan.areas.find((area) => area.name === chatId)?.collections ?? [];
    const outcomes = getTurnOutcomes(latestReply.activity);
    const hasProblems = (name: string) =>
        collections.some((collection) => collection.name === name && collection.problems.length > 0);
    const replies = getSuggestedReplies({
        failed: outcomes.failed.filter(hasProblems),
        kept: outcomes.kept.filter(hasProblems),
    });

    if (replies.length === 0) {
        return null;
    }

    return (
        <div role="group" aria-label="Suggested replies" className="flex flex-wrap gap-2">
            {replies.map((reply) => (
                <Button
                    key={reply.label}
                    variant="outline"
                    size="sm"
                    disabled={!canSendMessage}
                    onClick={() => void session.askArea(chatId, { text: reply.prompt, mentions: [] })}
                >
                    {reply.label}
                </Button>
            ))}
        </div>
    );
}

function PromptBubble({ turn }: { turn: PlannerPromptTurn }) {
    return (
        <PlannerBubble>
            <PromptContent prompt={turn} />
        </PlannerBubble>
    );
}

function PromptContent({ prompt }: { prompt: PlannerPrompt }) {
    return (
        <>
            {prompt.mentions.length > 0 && (
                <div className="flex flex-wrap gap-1.5">
                    {prompt.mentions.map((collection) => (
                        <PlannerMentionChip key={collection} collection={collection} />
                    ))}
                </div>
            )}
            {prompt.text && <Text className="whitespace-pre-wrap">{prompt.text}</Text>}
        </>
    );
}
