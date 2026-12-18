import { Button } from "@/components/shadcn/ui/button";
import { Text } from "@/components/typography";
import {
    useAgentPlannerWorkspace,
    useCanSendMessage,
} from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { AgentPlannerReply } from "@/pages/setup/add-capability-wizard/steps/plan/chat/agent-planner-reply";
import {
    selectHasUnsavedEdits,
    selectIsChatWorking,
    selectShownChatId,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-plan";
import { selectAgentChat } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-frames";
import {
    answerQuestions,
    askPlanner,
    CONTINUE_BUILD_PROMPT,
    FIX_PROMPT,
    sendDraft,
    stopTurn,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    selectScenarioName,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type {
    AgentChatId,
    AgentPlannerState,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { PlannerAnswersBubble, PlannerTextBubble } from "@/pages/setup/planner/chat/planner-bubbles";
import { PlannerChatBottom } from "@/pages/setup/planner/chat/planner-chat-bottom";
import { PlannerChatPanel } from "@/pages/setup/planner/chat/planner-chat-panel";
import { PlannerComposerInput } from "@/pages/setup/planner/chat/planner-composer-input";
import { PlannerTranscriptScroller } from "@/pages/setup/planner/chat/planner-transcript-scroller";
import { getChatPhase, getLatestReply, getPendingQuestions } from "@/pages/setup/planner/session/planner-turns";

/** Switching to another chat never stops the one left. */
export function AgentPlannerChat() {
    const chatId = useAgentPlannerStore(selectShownChatId);
    const setChatOpen = useAgentPlannerStore((state) => state.setChatOpen);
    const status = useChatStatus(chatId);
    const waitingTitle = useAgentPlannerStore((state) => selectWaitingTitle(state, chatId));

    return (
        <PlannerChatPanel
            title={chatId === null ? "Plan chat" : `${chatId} chat`}
            status={status}
            transcript={<AgentPlannerTranscript key={chatId ?? ""} chatId={chatId} />}
            bottom={
                <>
                    {waitingTitle && (
                        <Text variant="caption">
                            The {waitingTitle} chat starts when you build this agent. Until then, the planner answers
                            here.
                        </Text>
                    )}
                    <ChatBottom key={chatId ?? ""} chatId={chatId} />
                </>
            }
            onHide={() => setChatOpen(false)}
        />
    );
}

function selectWaitingTitle(state: AgentPlannerState, chatId: AgentChatId) {
    const { view } = state;

    if (chatId !== null || view.type !== "scenario") {
        return null;
    }

    return view.key === null ? "new agent" : selectScenarioName(state, view.key);
}

function useChatStatus(chatId: AgentChatId): string {
    const chat = useAgentPlannerStore((state) => selectAgentChat(state, chatId));
    const hasScenarios = useAgentPlannerStore((state) => state.scenarios !== null);
    const errorCount = useAgentPlannerStore((state) =>
        chatId === null ? 0 : (state.entries[chatId]?.errors.length ?? 0),
    );
    const latestReply = getLatestReply(chat.turns);

    switch (getChatPhase(chat)) {
        case "working":
            if (chatId !== null) {
                return "Building the agent";
            }

            return hasScenarios ? "Working" : "Proposing scenarios";
        case "awaitingAnswers":
            return "Waiting for your answers";
        default:
            if (latestReply?.status === "stopped") {
                return "Stopped";
            }

            if (latestReply?.status === "failed") {
                return "Failed";
            }

            if (errorCount > 0) {
                return errorCount === 1 ? "1 error to fix" : `${errorCount} errors to fix`;
            }

            return chatId === null && hasScenarios ? "Plan ready" : "Ready";
    }
}

function AgentPlannerTranscript({ chatId }: { chatId: AgentChatId }) {
    const turns = useAgentPlannerStore((state) => selectAgentChat(state, chatId).turns);
    const hasPlan = useAgentPlannerStore((state) => state.hasPlan);
    const isRegistered = useAgentPlannerStore((state) => chatId !== null && chatId in state.entries);
    const latestReplyId = getLatestReply(turns)?.id;

    return (
        <PlannerTranscriptScroller latestReplyId={latestReplyId}>
            {turns.length === 0 && (chatId === null ? hasPlan : isRegistered) && (
                <Text variant="muted" className="rounded-md border border-dashed px-2.5 py-2">
                    {chatId === null
                        ? "The conversation from before is not shown here. The plan is up to date, and the planner remembers what was said."
                        : "This agent's conversation from before is not shown here. The agent is up to date, and the agent creator remembers what was said."}
                </Text>
            )}
            {turns.map((turn) => {
                switch (turn.kind) {
                    case "prompt":
                        return <PlannerTextBubble key={turn.id} text={turn.text} />;
                    case "answers":
                        return <PlannerAnswersBubble key={turn.id} turn={turn} />;
                    case "planner":
                        return (
                            <AgentPlannerReply
                                key={turn.id}
                                chatId={chatId}
                                turn={turn}
                                isLatest={turn.id === latestReplyId}
                            />
                        );
                }
            })}
            {chatId !== null && <SuggestedReplies chatId={chatId} />}
        </PlannerTranscriptScroller>
    );
}

/** A stopped build can go on where it stopped; tools that failed can be fixed. */
function SuggestedReplies({ chatId }: { chatId: string }) {
    const canSendMessage = useCanSendMessage(chatId);
    const latestReply = useAgentPlannerStore((state) => getLatestReply(selectAgentChat(state, chatId).turns));
    const hasErrors = useAgentPlannerStore((state) => (state.entries[chatId]?.errors.length ?? 0) > 0);
    const replies = [
        ...(latestReply?.status === "stopped" ? [{ label: "Continue the build", prompt: CONTINUE_BUILD_PROMPT }] : []),
        ...(latestReply?.status === "done" && hasErrors ? [{ label: "Fix it", prompt: FIX_PROMPT }] : []),
    ];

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
                    onClick={() => void askPlanner(chatId, reply.prompt)}
                >
                    {reply.label}
                </Button>
            ))}
        </div>
    );
}

function ChatBottom({ chatId }: { chatId: AgentChatId }) {
    const { composerRef } = useAgentPlannerWorkspace();
    const canSendMessage = useCanSendMessage(chatId);
    const chat = useAgentPlannerStore((state) => selectAgentChat(state, chatId));
    const hasUnsavedEdits = useAgentPlannerStore(selectHasUnsavedEdits);
    const questions = getPendingQuestions(chat);
    const latestReply = getLatestReply(chat.turns);

    return (
        <PlannerChatBottom
            composerRef={composerRef}
            composer={<AgentPlannerComposer chatId={chatId} />}
            questions={questions}
            latestReplyId={latestReply?.id ?? null}
            asker={chatId === null ? "The planner" : "The agent creator"}
            canAnswer={getChatPhase(chat) === "awaitingAnswers" && canSendMessage}
            unsavedNote={hasUnsavedEdits ? "Save or discard your changes to send your answers." : null}
            onAnswer={(answers) => void answerQuestions(chatId, answers)}
        />
    );
}

/** While a turn runs, what the operator writes waits here, to be sent once it is done or stopped. */
function AgentPlannerComposer({ chatId }: { chatId: AgentChatId }) {
    const { composerRef, isBusy } = useAgentPlannerWorkspace();
    const canSendMessage = useCanSendMessage(chatId);
    const isWorking = useAgentPlannerStore((state) => selectIsChatWorking(state, chatId));
    const hasUnsavedEdits = useAgentPlannerStore(selectHasUnsavedEdits);
    const hasScenarios = useAgentPlannerStore((state) => state.scenarios !== null);
    const draft = useAgentPlannerStore((state) => selectAgentChat(state, chatId).draft);
    const setDraft = useAgentPlannerStore((state) => state.setDraft);
    const isProposing = isWorking && chatId === null && !hasScenarios;
    const asked = chatId === null ? "the planner" : "the agent creator";

    return (
        <PlannerComposerInput
            ref={composerRef}
            label={`Message for ${asked}`}
            placeholder={describePlaceholder({ asked, isWorking, hasUnsavedEdits, isOpenChat: chatId === null })}
            value={draft}
            isWorking={isWorking}
            canWrite={isWorking ? !isBusy && !isProposing : canSendMessage}
            canSendMessage={canSendMessage}
            stopLabel={chatId === null ? "Stop the planner" : "Stop the agent creator"}
            onChange={(event) => setDraft(chatId, event.target.value)}
            onSend={() => void sendDraft(chatId)}
            onStop={() => void stopTurn(chatId)}
        />
    );
}

function describePlaceholder({
    asked,
    isWorking,
    hasUnsavedEdits,
    isOpenChat,
}: {
    asked: string;
    isWorking: boolean;
    hasUnsavedEdits: boolean;
    isOpenChat: boolean;
}): string {
    if (isWorking) {
        return isOpenChat
            ? "The planner is working. Stop it to send a new message."
            : "The agent creator is working. Stop it to send a new message.";
    }

    if (hasUnsavedEdits) {
        return `Save or discard your changes to message ${asked}.`;
    }

    return isOpenChat ? "Ask the planner for other scenarios." : "Ask the agent creator for a change.";
}
