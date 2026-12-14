import { useMemo, useRef } from "react";
import { useAsync } from "react-async-hook";
import { BackupHistoryFilterQuery } from "commands/database/tasks/getBackupHistoryCommand";
import { useResizeObserver } from "components/hooks/useResizeObserver";
import { useServices } from "components/hooks/useServices";
import { useTimelineZoom } from "components/common/timeline/useTimelineZoom";
import { getGridStart, getTimelineStep, TimeRange } from "components/common/timeline/timelineUtils";
import { BackupHistoryFilters, getServerTriggers, getTimespanStart, TrackLoading } from "./backupHistoryUtils";
import BackupHistoryTimeline = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryTimeline;

interface UseBackupHistoryTimelineProps {
    databaseName: string | null;
    filters: BackupHistoryFilters;
    now: Date;
    timespanInDays: number;
    refreshKey: number;
    trackLoading: TrackLoading;
    onTimelineLoaded: (timeline: BackupHistoryTimeline) => void;
}

export type BackupHistoryTimelineState = ReturnType<typeof useBackupHistoryTimeline>;

export function useBackupHistoryTimeline({
    databaseName,
    filters,
    now,
    timespanInDays,
    refreshKey,
    trackLoading,
    onTimelineLoaded,
}: UseBackupHistoryTimelineProps) {
    const { tasksService } = useServices();
    const containerRef = useRef<HTMLDivElement>(null);
    const { width } = useResizeObserver({ ref: containerRef });

    const fullRange = useMemo<TimeRange>(
        () => ({ start: getTimespanStart(now, timespanInDays), end: now }),
        [now, timespanInDays]
    );
    const zoom = useTimelineZoom(fullRange, timespanInDays);
    const stepInMs = width == null ? null : getTimelineStep(zoom.range, width);

    const serverQuery = useMemo<BackupHistoryFilterQuery>(
        () => ({
            databaseNames: databaseName == null ? filters.databaseNames : [databaseName],
            from: zoom.range.start,
            to: zoom.range.end,
            taskName: filters.taskName,
            triggers: getServerTriggers(filters.triggers),
            runTypes: filters.runTypes,
            nodeTags: filters.nodeTags,
            statuses: filters.statuses,
        }),
        [databaseName, zoom.range, filters]
    );

    const asyncTimeline = useAsync(
        async () => {
            if (stepInMs == null) {
                return null;
            }

            const range = zoom.range;
            const timeline = await trackLoading(
                tasksService.getBackupHistoryTimeline({
                    ...serverQuery,
                    from: range.start,
                    bucketsStart: getGridStart(range, stepInMs),
                    bucketSizeInMs: stepInMs,
                })
            );

            return { timeline, range, stepInMs };
        },
        [serverQuery, stepInMs, refreshKey],
        {
            setLoading: (state) => ({ ...state, loading: true }),
            onSuccess: (result, { isCurrent }) => {
                if (result && isCurrent()) {
                    onTimelineLoaded(result.timeline);
                }
            },
        }
    );

    return { containerRef, zoom, stepInMs, serverQuery, asyncTimeline };
}
