import { TimeRange } from "components/common/timeline/timelineUtils";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import { mapToTimelineGroups } from "./backupHistoryUtils";
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;

const MINUTE_IN_MS = 60_000;
const HOUR_IN_MS = 60 * MINUTE_IN_MS;

const RANGE: TimeRange = {
    start: new Date("2026-11-26T00:00:00.000Z"),
    end: new Date("2026-11-26T12:00:00.000Z"),
};

describe("mapToTimelineGroups", () => {
    it("draws a backup until it finished and keeps its time slot for zooming", () => {
        const [cell] = getCells([run("2026-11-26T02:00:18.000Z", 2 * HOUR_IN_MS + 4 * MINUTE_IN_MS)], MINUTE_IN_MS);

        expect(cell.start).toEqual(new Date("2026-11-26T02:00:00.000Z"));
        expect(cell.end).toEqual(new Date("2026-11-26T04:04:18.000Z"));
        expect(cell.bucketRange.end).toEqual(new Date("2026-11-26T02:01:00.000Z"));
    });

    it("keeps a short backup in its time slot", () => {
        const [cell] = getCells([run("2026-11-26T02:10:00.000Z", 5_000)], HOUR_IN_MS);

        expect(cell.end).toEqual(new Date("2026-11-26T03:00:00.000Z"));
    });

    it("stops a backup at the next backup of the same task", () => {
        const cells = getCells(
            [run("2026-11-26T02:00:00.000Z", 2 * HOUR_IN_MS), run("2026-11-26T03:00:00.000Z", MINUTE_IN_MS)],
            MINUTE_IN_MS
        );

        expect(cells[0].end).toEqual(new Date("2026-11-26T03:00:00.000Z"));
    });

    it("stops a backup at the end of the timeline", () => {
        const [cell] = getCells([run("2026-11-26T11:00:00.000Z", 2 * HOUR_IN_MS)], MINUTE_IN_MS);

        expect(cell.end).toEqual(RANGE.end);
    });
});

function run(createdAt: string, durationInMs: number): BackupHistoryRun {
    return {
        ...BackupHistoryStubs.historyRun(),
        CreatedAt: createdAt,
        LastFullBackup: createdAt,
        DurationInMs: durationInMs,
    };
}

function getCells(runs: BackupHistoryRun[], stepInMs: number) {
    const history = { ...BackupHistoryStubs.emptyHistory(), Runs: runs };
    const timeline = BackupHistoryStubs.timeline(history, {
        from: RANGE.start,
        to: RANGE.end,
        bucketsStart: RANGE.start,
        bucketSizeInMs: stepInMs,
    });

    return mapToTimelineGroups(timeline, RANGE, stepInMs, false)[0].rows[0].cells;
}
