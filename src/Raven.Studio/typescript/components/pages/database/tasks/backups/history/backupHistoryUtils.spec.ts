import { MS_IN } from "common/constants/time";
import genUtils from "common/generalUtils";
import { TimeRange } from "components/common/timeline/timelineUtils";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import { formatDate, mapToTimelineGroups } from "./backupHistoryUtils";
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;

const RANGE: TimeRange = {
    start: new Date("2026-11-26T00:00:00.000Z"),
    end: new Date("2026-11-26T12:00:00.000Z"),
};

describe("mapToTimelineGroups", () => {
    it("draws a backup until it finished and keeps its time slot for zooming", () => {
        const [cell] = getCells([run("2026-11-26T02:00:18.000Z", 2 * MS_IN.hour + 4 * MS_IN.minute)], MS_IN.minute);

        expect(cell.start).toEqual(new Date("2026-11-26T02:00:00.000Z"));
        expect(cell.end).toEqual(new Date("2026-11-26T04:04:18.000Z"));
        expect(cell.bucketRange.end).toEqual(new Date("2026-11-26T02:01:00.000Z"));
    });

    it("keeps a short backup in its time slot", () => {
        const [cell] = getCells([run("2026-11-26T02:10:00.000Z", 5_000)], MS_IN.hour);

        expect(cell.end).toEqual(new Date("2026-11-26T03:00:00.000Z"));
    });

    it("stops a backup at the next backup of the same task", () => {
        const cells = getCells(
            [run("2026-11-26T02:00:00.000Z", 2 * MS_IN.hour), run("2026-11-26T03:00:00.000Z", MS_IN.minute)],
            MS_IN.minute
        );

        expect(cells[0].end).toEqual(new Date("2026-11-26T03:00:00.000Z"));
    });

    it("stops a backup at the end of the timeline", () => {
        const [cell] = getCells([run("2026-11-26T11:00:00.000Z", 2 * MS_IN.hour)], MS_IN.minute);

        expect(cell.end).toEqual(RANGE.end);
    });

    it("gives each database only the overlaps of its own tasks", () => {
        const runs: BackupHistoryRun[] = [
            run("2026-11-26T02:00:00.000Z", 30 * MS_IN.minute),
            { ...run("2026-11-26T02:10:00.000Z", 10 * MS_IN.minute), TaskId: 2, TaskName: "Weekly snapshot" },
            { ...run("2026-11-26T05:00:00.000Z", 30 * MS_IN.minute), DatabaseName: "db2" },
            {
                ...run("2026-11-26T05:10:00.000Z", 10 * MS_IN.minute),
                DatabaseName: "db2",
                TaskId: 2,
                TaskName: "Weekly snapshot",
            },
        ];

        const [node] = getGroups(runs, MS_IN.hour, null);

        expect(node.overlaps).toHaveLength(2);
        expect(node.subgroups.map((database) => [database.title, database.overlaps.map((x) => x.names)])).toEqual([
            ["db1", [["db1 / Daily backup", "db1 / Weekly snapshot"]]],
            ["db2", [["db2 / Daily backup", "db2 / Weekly snapshot"]]],
        ]);
    });

    it("names the tasks of other databases in the overlaps of one database", () => {
        const runs: BackupHistoryRun[] = [
            run("2026-11-26T02:00:00.000Z", 30 * MS_IN.minute),
            { ...run("2026-11-26T02:10:00.000Z", 10 * MS_IN.minute), DatabaseName: "db2" },
            { ...run("2026-11-26T02:15:00.000Z", 10 * MS_IN.minute), DatabaseName: "db3" },
        ];

        const [node] = getGroups(runs, MS_IN.hour, "db1");

        expect(node.overlaps.map((x) => x.names)).toEqual([
            ["Daily backup", "db2 / Daily backup", "db3 / Daily backup"],
        ]);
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

function getGroups(runs: BackupHistoryRun[], stepInMs: number, databaseName: string | null) {
    const history = { ...BackupHistoryStubs.emptyHistory(), Runs: runs };
    const timeline = BackupHistoryStubs.timeline(history, {
        from: RANGE.start,
        to: RANGE.end,
        bucketsStart: RANGE.start,
        bucketSizeInMs: stepInMs,
    });

    return mapToTimelineGroups(timeline, RANGE, stepInMs, databaseName);
}

function getCells(runs: BackupHistoryRun[], stepInMs: number) {
    return getGroups(runs, stepInMs, "db1")[0].sections[0].rows[0].cells;
}

describe("formatDate", () => {
    it("dates a series of skipped backups by its first skip, which the server sorts the list by", () => {
        const series = BackupHistoryStubs.historyRun({ status: "Skipped", runType: "Incremental", skippedCount: 480 });

        expect(formatDate(series)).toBe(genUtils.formatUtcDateAsLocal(series.CreatedAt));
        expect(series.LastSkippedAt).not.toBe(series.CreatedAt);
    });
});
