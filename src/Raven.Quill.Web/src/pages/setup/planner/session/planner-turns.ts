import type { OpenQuestion } from "@/api/generated/server-api";
import { toError } from "@/components/form/wizard/wizard-step-error";

/** Quill ends a stream with this error frame after a stop. */
export const STOPPED_TURN_ERROR = "The turn was stopped.";

/** `recommended` indexes into `options`; a question without options is answered in the operator's own words. */
export type PlannerQuestion = { question: string; options: string[]; recommended: number | null };

export type PlannerAnswer = { question: string; answer: string };

export type PlannerTurnStatus = "working" | "done" | "stopped" | "failed";

export type PlannerTurnEnding = { error: string | null; isStopped: boolean };

export type PlannerChatPhase = "idle" | "working" | "awaitingAnswers" | "ready";

/** The stream failed after the agent had finished the turn, which leaves the turn itself intact. */
export type PlannerLateError = { type: "lateError"; message: string };

export type PlannerAnswersTurn = {
    kind: "answers";
    id: string;
    answers: PlannerAnswer[];
};

export type PlannerReplyTurnOf<Activity> = {
    kind: "planner";
    id: string;
    /** The turn that opened the chat: the first proposal, or the first build. */
    isOpening: boolean;
    status: PlannerTurnStatus;
    activity: (Activity | PlannerLateError)[];
    reply: string | null;
    gaps: string[];
    questions: PlannerQuestion[];
    error: string | null;
    errorCode: string | null;
};

type AnyTurn = { kind: string; id: string };

type ChatTurns = { turns: readonly (AnyTurn | PlannerReplyTurnOf<unknown>)[] };

type ReplyOf<Turn> = Extract<Turn, PlannerReplyTurnOf<unknown>>;

const NO_QUESTIONS: PlannerQuestion[] = [];

let nextTurnId = 0;

export function createTurnId(): string {
    nextTurnId += 1;
    return `planner-turn-${nextTurnId}`;
}

export function createReplyTurn<Activity>(isOpening: boolean): PlannerReplyTurnOf<Activity> {
    return {
        kind: "planner",
        id: createTurnId(),
        isOpening,
        status: "working",
        activity: [],
        reply: null,
        gaps: [],
        questions: [],
        error: null,
        errorCode: null,
    };
}

function isReplyTurn<Turn extends AnyTurn>(turn: Turn): turn is ReplyOf<Turn> {
    return turn.kind === "planner";
}

export function getLatestReply<Turn extends AnyTurn>(turns: readonly Turn[]): ReplyOf<Turn> | undefined {
    return turns.findLast(isReplyTurn);
}

export function updateReplyTurn<Turn extends AnyTurn>(
    turns: Turn[],
    update: (turn: ReplyOf<Turn>) => ReplyOf<Turn>,
): Turn[] {
    const last = turns.at(-1);

    if (!last || !isReplyTurn(last)) {
        return turns;
    }

    return [...turns.slice(0, -1), update(last)];
}

export function isChatWorking(chat: ChatTurns): boolean {
    return getLatestReply(chat.turns)?.status === "working";
}

/** Questions can only be answered in a turn the agent finished; any other ending leaves nothing to answer. */
export function getPendingQuestions(chat: ChatTurns): PlannerQuestion[] {
    const latestTurn = chat.turns.at(-1);

    if (!latestTurn || !isReplyTurn(latestTurn) || latestTurn.status !== "done") {
        return NO_QUESTIONS;
    }

    return latestTurn.questions;
}

export function getChatPhase(chat: ChatTurns): PlannerChatPhase {
    const latestReply = getLatestReply(chat.turns);

    if (!latestReply) {
        return "idle";
    }

    if (latestReply.status === "working") {
        return "working";
    }

    return getPendingQuestions(chat).length > 0 ? "awaitingAnswers" : "ready";
}

/** A turn the agent already finished keeps its outcome: the plan is saved by then. */
export function failTurn<Turn extends PlannerReplyTurnOf<unknown>>(
    turn: Turn,
    error: string,
    errorCode: string | null,
): Turn {
    if (turn.status === "done") {
        return { ...turn, activity: [...turn.activity, { type: "lateError", message: error }] };
    }

    if (error === STOPPED_TURN_ERROR) {
        return { ...turn, status: "stopped" };
    }

    return { ...turn, status: "failed", error, errorCode };
}

/** A stream that ends before the agent says it is done left the turn unfinished, unless the operator disconnected it. */
export function endReplyTurn<Turn extends AnyTurn>(turns: Turn[], { error, isStopped }: PlannerTurnEnding): Turn[] {
    return updateReplyTurn(turns, (turn) => {
        if (error !== null) {
            return failTurn(turn, error, null);
        }

        if (turn.status !== "working") {
            return turn;
        }

        if (isStopped) {
            return { ...turn, status: "stopped" };
        }

        return { ...turn, status: "failed", error: "The planner ended its turn without finishing it." };
    });
}

export function toPlannerQuestion({ question, options, recommended }: OpenQuestion): PlannerQuestion {
    const isRecommendationValid = recommended != null && recommended >= 0 && recommended < options.length;

    return { question, options, recommended: isRecommendationValid ? recommended : null };
}

export function toTurnEnding(streamError: unknown, isAborted: boolean): PlannerTurnEnding {
    if (streamError === null) {
        return { error: null, isStopped: false };
    }

    return isAborted ? { error: null, isStopped: true } : { error: toError(streamError).message, isStopped: false };
}

/**
 * Resolves to the error that broke the stream, or null once it ran to its end or a newer turn took over.
 * Aborting the request only disconnects this browser; the server ends a turn on a stop request.
 */
export async function receiveFrames<Frame>(
    openStream: () => AsyncGenerator<Frame>,
    isCurrentTurn: () => boolean,
    receiveFrame: (frame: Frame) => void,
): Promise<unknown> {
    try {
        for await (const frame of openStream()) {
            if (!isCurrentTurn()) {
                break;
            }

            receiveFrame(frame);
        }

        return null;
    } catch (error) {
        return error;
    }
}
