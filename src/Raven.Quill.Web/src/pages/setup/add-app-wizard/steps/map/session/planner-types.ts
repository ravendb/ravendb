import type {
    AbsorbedTable,
    CdcSinkTableConfig,
    DroppedTable,
    MigrationProposal,
    PlanEntryStatus,
    ProposedArea,
    ProposedCollection as ProposedCollectionDto,
} from "@/api/generated/server-api";
import type { AppFormData } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import type { SourceTableRef } from "@/pages/setup/add-app-wizard/discover-utils";
import type {
    PlannerAnswersTurn,
    PlannerLateError,
    PlannerReplyTurnOf,
} from "@/pages/setup/planner/session/planner-turns";

/** A table the planner named, with the selected table the name means; null when it fits none. */
type WithTableRef<Named> = Named & { tableRef: SourceTableRef | null };

export type ProposedCollection = Omit<ProposedCollectionDto, "absorbs"> & {
    rootTableRef: SourceTableRef | null;
    absorbs: WithTableRef<AbsorbedTable>[];
};

export type PlannerArea = Omit<ProposedArea, "collections"> & { collections: ProposedCollection[] };

export type PlannerProposal = Omit<MigrationProposal, "areas" | "dropped"> & {
    areas: PlannerArea[];
    dropped: WithTableRef<DroppedTable>[];
};

/** The selected table a configuration reads from, and the same for each of its embedded tables, in their order. */
export type ConfigTableRef = { table: SourceTableRef | null; embeddedTables: ConfigTableRef[] };

export type SelectedTables = AppFormData["verifySchema"]["tables"];

export type PlannerEntry = {
    name: string;
    area: string | null;
    status: PlanEntryStatus;
    version: number;
    rationale: string | null;
    config: CdcSinkTableConfig | null;
    tableRef: ConfigTableRef | null;
    warnings: string[];
};

export type PlannerEdit = {
    /** The area the collection is in before the save; every change sent for it names this area. */
    area: string;
    /** Null when the mapping is unchanged. A changed collection name in it is a rename. */
    config: CdcSinkTableConfig | null;
    isRemoved: boolean;
};

/** An area's name, or null for the proposal agent's chat. */
export type PlannerChatId = string | null;

export type PlannerView = { area: string | null; collection: string | null };

export type PlannerActivity =
    | { type: "proposal" }
    | { type: "conventions"; propertyCase: string; propertyLanguage: string | null; notes: string | null }
    | { type: "registered"; collection: string; version: number; warningCount: number }
    | { type: "rejected"; collection: string; errorCount: number; isChange: boolean }
    /** An attempt failed and the agent is still working on the collection. */
    | { type: "transientError"; collection: string; errors: string[] }
    | { type: "removed"; collection: string; reason: string | null }
    | { type: "note"; text: string }
    | PlannerLateError;

export type PlannerPrompt = { text: string; mentions: string[] };

export type PlannerPromptTurn = {
    kind: "prompt";
    id: string;
    /** Build asked for the collections left at the time; running it again asks for those left by then. */
    isBuildRequest: boolean;
} & PlannerPrompt;

export type PlannerReplyTurn = PlannerReplyTurnOf<PlannerActivity>;

export type PlannerTurn = PlannerPromptTurn | PlannerAnswersTurn | PlannerReplyTurn;

/** What this browser saw of one agent's conversation; the server keeps the whole conversation. */
export type PlannerChat = {
    turns: PlannerTurn[];
    /** Disconnects this chat's stream. Only migrationStop ends the turn on the server. */
    abortController: AbortController | null;
    draft: string;
    mentions: string[];
};
