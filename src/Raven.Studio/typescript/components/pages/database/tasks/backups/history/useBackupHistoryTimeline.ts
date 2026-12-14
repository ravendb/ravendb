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
    isEnabled: boolean;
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
    isEnabled,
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

    const currentRequest = useMemo(
        () => ({ serverQuery, range: zoom.range, stepInMs, refreshKey }),
        [serverQuery, zoom.range, stepInMs, refreshKey]
    );
    const timelineRequest = useRef(currentRequest);
    if (isEnabled) {
        timelineRequest.current = currentRequest;
    }
    const request = timelineRequest.current;

    const asyncTimeline = useAsync(
        async () => {
            if (request.stepInMs == null) {
                return null;
            }

            const timeline = await trackLoading(
                tasksService.getBackupHistoryTimeline({
                    ...request.serverQuery,
                    from: request.range.start,
                    bucketsStart: getGridStart(request.range, request.stepInMs),
                    bucketSizeInMs: request.stepInMs,
                })
            );

            return { timeline, range: request.range, stepInMs: request.stepInMs };
        },
        [request],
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
