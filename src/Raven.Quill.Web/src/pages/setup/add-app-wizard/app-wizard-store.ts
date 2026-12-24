import { create } from "zustand";
import type { DiscoverResponse } from "@/api/generated/server-api";
import {
    getAncestorTablePaths,
    type MapActiveTable,
} from "@/pages/setup/add-app-wizard/steps/map-tables/map-tables-types";
import type { MapOrigin } from "@/pages/setup/add-app-wizard/steps/map/map-source-options";
import {
    createPlannerSlice,
    type PlannerActions,
    type RestoredPlannerSession,
} from "@/pages/setup/add-app-wizard/steps/map/session/planner-slice";
import { initialPlannerState, type PlannerState } from "@/pages/setup/add-app-wizard/steps/map/session/planner-state";

/** Outcome of a connect attempt together with the connect key it ran with. */
export type ConnectionAttempt = { key: string; error: Error | null };

/** Identity of a selected source table, as the verify step's form rows carry it. */
export type SelectedSourceTable = { sourceTableSchema: string | null; sourceTableName: string };

/** What a reloaded wizard takes back from the draft the server stored for its slug. */
export type DraftStoreState = Pick<
    SetupWizardState,
    "discoverResult" | "discoverSchemas" | "hasEditedSlug" | "connectKey" | "connectionAttempt"
> & {
    planner: RestoredPlannerSession | null;
};

export type SetupWizardState = PlannerState &
    PlannerActions & {
        reset: () => void;
        discoverResult: DiscoverResponse | null;
        discoverSchemas: string[];
        setDiscoverResult: (result: DiscoverResponse, discoverSchemas: string[]) => void;
        clearDiscoverSchemas: () => void;
        /** Slug of the app being edited; null while a new app is being created. */
        editedAppSlug: string | null;
        hasEditedSlug: boolean;
        setHasEditedSlug: (hasEdited: boolean) => void;
        startEditingApp: (
            slug: string,
            discoverSchemas: string[],
            initialSelectedTables: SelectedSourceTable[],
        ) => void;
        /**
         * Table selection the wizard started from - the edited app's own configuration, or an imported
         * file. Null while a new app is built from scratch. The verify step's stepper badge compares
         * against it to flag a changed selection.
         */
        initialSelectedTables: SelectedSourceTable[] | null;
        setInitialSelectedTables: (tables: SelectedSourceTable[]) => void;
        resumeDraft: (draft: DraftStoreState) => void;
        /**
         * Last connect attempt made via "Test connection" (or a previous Next). Both the verified state and
         * the failure alert are derived from it, so neither survives an edit to the connection inputs.
         */
        connectionAttempt: ConnectionAttempt | null;
        setConnectionAttempt: (attempt: ConnectionAttempt) => void;
        /**
         * The keys below record what the wizard already did for a given set of inputs, so a step can skip
         * work when nothing it depends on changed. Everything the server keeps per app - the discovery, the
         * CDC dry run, the stored map configuration - is keyed by connectKey, because that is the state
         * document those calls wrote into.
         */
        connectKey: string | null;
        setConnectKey: (key: string) => void;
        /**
         * What produced the mapping the editor holds, so applying the same plan again does not throw away
         * edits made in the editor since.
         */
        mapOrigin: MapOrigin | null;
        setMapOrigin: (origin: MapOrigin | null) => void;
        mapTablesKey: string | null;
        setMapTablesKey: (key: string) => void;
        mapActiveTable: MapActiveTable | null;
        setMapActiveTable: (table: MapActiveTable | null) => void;
        /** Bumped by focusMapTable so the explorer scrolls the focused table into view. */
        mapFocusRequestId: number;
        focusMapTable: (table: MapActiveTable) => void;
        mapTablesFilter: string;
        setMapTablesFilter: (filter: string) => void;
        mapExpandedPaths: Record<string, boolean>;
        toggleMapTableExpanded: (path: string) => void;
        expandMapTable: (path: string) => void;
        setAllMapTablesExpanded: (paths: Record<string, boolean>) => void;
        removeMapTableUiState: (path: string) => void;
        resetMapTablesUiState: () => void;
        isMapTablesRawView: boolean;
        mapTablesRawContent: string;
        /** Whether the editor's content still parses into tables. Recorded by the writer, which parses
         * anyway, so nothing has to re-parse a whole mapping to answer it. */
        isMapTablesRawContentValid: boolean;
        openMapTablesRawView: (content: string) => void;
        closeMapTablesRawView: () => void;
        setMapTablesRawContent: (content: string, isValid: boolean) => void;
    };

const initialState: Pick<
    SetupWizardState,
    | "discoverResult"
    | "discoverSchemas"
    | "editedAppSlug"
    | "hasEditedSlug"
    | "initialSelectedTables"
    | "connectKey"
    | "connectionAttempt"
    | "mapOrigin"
    | "mapTablesKey"
    | "mapActiveTable"
    | "mapFocusRequestId"
    | "mapTablesFilter"
    | "mapExpandedPaths"
    | "isMapTablesRawView"
    | "mapTablesRawContent"
    | "isMapTablesRawContentValid"
> = {
    discoverResult: null,
    discoverSchemas: [],
    editedAppSlug: null,
    hasEditedSlug: false,
    initialSelectedTables: null,
    connectKey: null,
    connectionAttempt: null,
    mapOrigin: null,
    mapTablesKey: null,
    mapActiveTable: null,
    mapFocusRequestId: 0,
    mapTablesFilter: "",
    mapExpandedPaths: {},
    isMapTablesRawView: false,
    mapTablesRawContent: "",
    isMapTablesRawContentValid: true,
};

export const useSetupWizardStore = create<SetupWizardState>((set, get, store) => ({
    ...initialState,
    ...initialPlannerState,
    ...createPlannerSlice(set, get, store),
    reset: () => {
        get().resetPlannerState();
        set(initialState);
    },
    setDiscoverResult: (result, discoverSchemas) =>
        set({
            discoverResult: result,
            discoverSchemas,
        }),
    // Without the connect key, the next connect discovers again, also when the connection is back to the old one.
    clearDiscoverSchemas: () => set({ discoverSchemas: [], connectKey: null }),
    // The app's schemas are seeded too - discovery only covers the default one otherwise, and
    // tables it misses cannot be verified.
    startEditingApp: (slug, discoverSchemas, initialSelectedTables) =>
        set({ editedAppSlug: slug, discoverSchemas, initialSelectedTables }),
    setHasEditedSlug: (hasEditedSlug) => set({ hasEditedSlug }),
    setInitialSelectedTables: (tables) => set({ initialSelectedTables: tables }),
    resumeDraft: ({ planner, ...draft }) => {
        set(draft);

        if (planner) {
            get().restorePlannerSession(planner);
        }
    },
    setConnectKey: (key) => set({ connectKey: key }),
    // The server takes on the source of every connect call, failed ones too, so what the wizard did for
    // another source has to run again before it can be relied on.
    setConnectionAttempt: (attempt) =>
        set((state) => ({
            connectionAttempt: attempt,
            ...(attempt.key === state.connectKey ? {} : { connectKey: null, mapTablesKey: null }),
        })),
    setMapOrigin: (origin) => set({ mapOrigin: origin }),
    setMapTablesKey: (key) => set({ mapTablesKey: key }),
    setMapActiveTable: (table) => set({ mapActiveTable: table }),
    focusMapTable: (table) =>
        set((state) => ({
            mapActiveTable: table,
            mapExpandedPaths: {
                ...state.mapExpandedPaths,
                ...Object.fromEntries(getAncestorTablePaths(table.path).map((path) => [path, true])),
            },
            mapFocusRequestId: state.mapFocusRequestId + 1,
        })),
    setMapTablesFilter: (filter) => set({ mapTablesFilter: filter }),
    toggleMapTableExpanded: (path) =>
        set((state) => ({
            mapExpandedPaths: { ...state.mapExpandedPaths, [path]: !state.mapExpandedPaths[path] },
        })),
    expandMapTable: (path) =>
        set((state) => ({
            mapExpandedPaths: { ...state.mapExpandedPaths, [path]: true },
        })),
    setAllMapTablesExpanded: (paths) => set({ mapExpandedPaths: paths }),
    removeMapTableUiState: (path) =>
        set((state) => ({
            mapActiveTable: null,
            mapExpandedPaths: Object.fromEntries(
                Object.entries(state.mapExpandedPaths).filter(
                    ([expandedPath]) => expandedPath !== path && !expandedPath.startsWith(`${path}.`),
                ),
            ),
        })),
    resetMapTablesUiState: () =>
        set({
            mapActiveTable: null,
            mapTablesFilter: "",
            mapExpandedPaths: {},
            isMapTablesRawView: false,
            mapTablesRawContent: "",
            isMapTablesRawContentValid: true,
        }),
    // The content is serialized from the form, so it parses by construction.
    openMapTablesRawView: (content) =>
        set({ isMapTablesRawView: true, mapTablesRawContent: content, isMapTablesRawContentValid: true }),
    closeMapTablesRawView: () =>
        set({ isMapTablesRawView: false, mapTablesRawContent: "", isMapTablesRawContentValid: true }),
    setMapTablesRawContent: (content, isValid) =>
        set({ mapTablesRawContent: content, isMapTablesRawContentValid: isValid }),
}));
