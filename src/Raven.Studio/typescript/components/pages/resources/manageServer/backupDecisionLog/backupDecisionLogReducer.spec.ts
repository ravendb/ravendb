import { ManageServerStubs } from "test/stubs/ManageServerStubs";
import { backupDecisionLogInitialState, backupDecisionLogReducer } from "./backupDecisionLogReducer";

describe("backupDecisionLogReducer", () => {
    const details = ManageServerStubs.backupDecisionLog();
    const loaded = backupDecisionLogReducer(backupDecisionLogInitialState, { type: "SnapshotLoaded", details });

    it("shows an error when the connection fails before the snapshot", () => {
        const state = backupDecisionLogReducer(backupDecisionLogInitialState, {
            type: "ConnectionFailed",
            failedAt: new Date(),
        });

        expect(state.status).toBe("error");
    });

    it("keeps the loaded snapshot and remembers the first drop while reconnecting", () => {
        const firstDrop = new Date("2026-12-08T09:05:00Z");
        const dropped = backupDecisionLogReducer(loaded, { type: "ConnectionFailed", failedAt: firstDrop });
        const droppedAgain = backupDecisionLogReducer(dropped, { type: "ConnectionFailed", failedAt: new Date() });

        expect(droppedAgain.status).toBe("reconnecting");
        expect(droppedAgain.details).toBe(loaded.details);
        expect(droppedAgain.disconnectedAt).toBe(firstDrop);
    });

    it("clears the reconnecting state when a new snapshot arrives", () => {
        const dropped = backupDecisionLogReducer(loaded, { type: "ConnectionFailed", failedAt: new Date() });
        const state = backupDecisionLogReducer(dropped, { type: "SnapshotLoaded", details });

        expect(state.status).toBe("success");
        expect(state.disconnectedAt).toBeNull();
    });

    it("shows an error when the server reports one after the snapshot", () => {
        const state = backupDecisionLogReducer(loaded, { type: "ServerErrorReceived" });

        expect(state.status).toBe("error");
    });

    it("keeps the filter options of the snapshot when an update arrives", () => {
        const state = backupDecisionLogReducer(loaded, {
            type: "UpdateLoaded",
            details: { ...details, Databases: null, Tasks: null, Entries: [] },
        });

        expect(state.details.Databases).toEqual(details.Databases);
        expect(state.details.Tasks).toEqual(details.Tasks);
        expect(state.details.Entries).toHaveLength(details.Entries.length);
    });
});
