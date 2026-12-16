import { formatCount } from "@/lib/format";
import type {
    AgentPlannerActivity,
    AgentReplyTurn,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";

type AgentTurnActivity = AgentReplyTurn["activity"][number];

export type AgentActivityRow = Exclude<AgentPlannerActivity, { type: "note" } | { type: "scenarios" }>;

/** The rows of a build: one per tool, its latest outcome, after the instructions. */
export function getAgentActivityRows(activity: AgentTurnActivity[]): AgentActivityRow[] {
    const rows = new Map<string, AgentActivityRow>();

    for (const item of activity) {
        switch (item.type) {
            case "instructions":
                rows.set("instructions", item);
                break;
            case "tool":
            case "retrying":
                rows.set(`tool:${item.tool}`, item);
                break;
            case "rejected":
                rows.set(`tool:${item.tool ?? ""}`, item);
                break;
        }
    }

    return [...rows.values()];
}

export function getLateErrors(activity: AgentTurnActivity[]): string[] {
    return activity.flatMap((item) => (item.type === "lateError" ? [item.message] : []));
}

export function getLatestAgentNote(activity: AgentTurnActivity[]): string | null {
    return activity.findLast((item) => item.type === "note")?.text ?? null;
}

export function getProposedCount(activity: AgentTurnActivity[]): number | null {
    return activity.findLast((item) => item.type === "scenarios")?.count ?? null;
}

export function getBuildHeadline(turn: AgentReplyTurn): { title: string; isDestructive: boolean } {
    const rows = getAgentActivityRows(turn.activity);
    const registered = rows.filter((row) => row.type === "tool" && row.outcome !== "removed").length;
    const failed = rows.filter((row) => row.type === "rejected").length;

    if (turn.status === "working") {
        return { title: "Building the agent", isDestructive: false };
    }

    const built = `Built ${formatCount(registered, "query tool")}`;

    return failed > 0
        ? { title: `${built}, ${formatCount(failed, "error")}`, isDestructive: true }
        : { title: built, isDestructive: false };
}

export function describeAgentRow(row: AgentActivityRow): string {
    switch (row.type) {
        case "instructions":
            return "Wrote the instructions";
        case "tool":
            return `${row.tool} ${row.outcome}`;
        case "retrying":
            return `${row.tool} retrying after an error`;
        case "rejected":
            return row.tool ? `${row.tool} failed` : "A tool failed";
    }
}
