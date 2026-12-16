import { Text } from "@/components/typography";
import { formatCount, joinList } from "@/lib/format";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { describeWork } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-activity";
import { PlannerComposer } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-composer";
import { PlannerTranscript } from "@/pages/setup/add-app-wizard/steps/map/chat/planner-transcript";
import {
    useCanSendMessage,
    useChatPhase,
    usePlannerWorkspace,
    useShownChatId,
} from "@/pages/setup/add-app-wizard/steps/map/planner-workspace-context";
import type { Plan, PlanCollection } from "@/pages/setup/add-app-wizard/steps/map/session/planner-plan";
import { selectChat, selectHasUnsavedEdits } from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";
import { usePlannerSession } from "@/pages/setup/add-app-wizard/steps/map/session/use-planner-session";
import { PlannerChatBottom } from "@/pages/setup/planner/chat/planner-chat-bottom";
import { PlannerChatPanel } from "@/pages/setup/planner/chat/planner-chat-panel";
import { getLatestReply, getPendingQuestions } from "@/pages/setup/planner/session/planner-turns";

/** Switching to another chat never stops the one left. */
export function PlannerChat({ plan }: { plan: Plan }) {
    const chatId = useShownChatId();
    const viewedArea = useSetupWizardStore((state) => state.plannerView.area);
    const setPlannerChatOpen = useSetupWizardStore((state) => state.setPlannerChatOpen);
    const isAreaWaiting = viewedArea !== null && chatId === null;
    const collections =
        chatId === null ? plan.collections : (plan.areas.find((area) => area.name === chatId)?.collections ?? []);
    const status = useChatStatus(chatId, collections);

    return (
        <PlannerChatPanel
            title={chatId === null ? "Plan chat" : `${chatId} chat`}
            status={status}
            transcript={<PlannerTranscript key={chatId ?? ""} chatId={chatId} plan={plan} />}
            bottom={
                <>
                    {isAreaWaiting && (
                        <Text variant="caption">
                            The {viewedArea} chat starts when you build this area. Until then, the planner answers here.
                        </Text>
                    )}
                    <ChatBottom key={chatId ?? ""} chatId={chatId} collections={collections} />
                </>
            }
            onHide={() => setPlannerChatOpen(false)}
        />
    );
}

function useChatStatus(chatId: string | null, collections: PlanCollection[]): string {
    const phase = useChatPhase(chatId);
    const latestReply = useSetupWizardStore((state) => getLatestReply(selectChat(state, chatId).turns));
    const hasProposal = useSetupWizardStore((state) => state.plannerProposal !== null);
    const failed = collections.filter((collection) => collection.state === "failed");

    switch (phase) {
        case "working":
            if (chatId !== null) {
                return latestReply ? describeWork(latestReply) : "Working";
            }

            return hasProposal ? "Updating the plan" : "Working on a first plan";
        case "awaitingAnswers":
            return "Waiting for your answers";
        default:
            if (latestReply?.status === "stopped") {
                return "Stopped";
            }

            if (chatId === null) {
                return hasProposal ? "Plan ready" : "Ready";
            }

            if (failed.length > 0) {
                const names =
                    failed.length <= 2
                        ? joinList(failed.map((collection) => collection.name))
                        : formatCount(failed.length, "collection");

                return `${names} ${failed.length === 1 ? "needs" : "need"} your attention`;
            }

            return "Ready";
    }
}

function ChatBottom({ chatId, collections }: { chatId: string | null; collections: PlanCollection[] }) {
    const { composerRef } = usePlannerWorkspace();
    const session = usePlannerSession();
    const canSendMessage = useCanSendMessage();
    const phase = useChatPhase(chatId);
    const questions = useSetupWizardStore((state) => getPendingQuestions(selectChat(state, chatId)));
    const latestReply = useSetupWizardStore((state) => getLatestReply(selectChat(state, chatId).turns));
    const hasUnsavedEdits = useSetupWizardStore(selectHasUnsavedEdits);

    return (
        <PlannerChatBottom
            composerRef={composerRef}
            composer={<PlannerComposer chatId={chatId} collections={collections} />}
            questions={questions}
            latestReplyId={latestReply?.id ?? null}
            asker={chatId === null ? "The planner" : `The ${chatId} agent`}
            canAnswer={phase === "awaitingAnswers" && canSendMessage}
            unsavedNote={hasUnsavedEdits ? "Save or discard your changes to send your answers." : null}
            questionsFootnote={
                chatId === null
                    ? "The planner updates the plan with your answers. The areas build after that."
                    : undefined
            }
            onAnswer={(answers) => void session.answer(chatId, answers)}
        />
    );
}
