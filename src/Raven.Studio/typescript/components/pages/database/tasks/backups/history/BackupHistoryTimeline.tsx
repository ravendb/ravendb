import { useMemo, useState } from "react";
import { EmptySet } from "components/common/EmptySet";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { Timeline } from "components/common/timeline/Timeline";
import { TimelineBreadcrumb, TimelineNavigation, TimelinePanel } from "components/common/timeline/TimelinePanel";
import { useTimelineCollapse } from "components/common/timeline/useTimelineCollapse";
import {
    formatTimelineDate,
    formatTimelineRange,
    getLaterHalf,
    intersectRanges,
    MIN_TIMELINE_STEP_IN_MS,
    snapRangeToStep,
    TimeRange,
} from "components/common/timeline/timelineUtils";
import { BackupRunAtLocationModal } from "./BackupRunDetailsModal";
import {
    BackupRunLocation,
    BackupTimelineCell,
    formatDurationInMs,
    getRunLocation,
    getStatusCounts,
    getStatusInfo,
    mapToTimelineGroups,
    RangeTexts,
    TIMELINE_LEGEND,
} from "./backupHistoryUtils";
import { BackupHistoryTimelineState } from "./useBackupHistoryTimeline";

interface BackupHistoryTimelineProps {
    state: BackupHistoryTimelineState;
    isServerWide: boolean;
    rangeTexts: RangeTexts;
    onBackToNow: () => void;
}

export function BackupHistoryTimeline({ state, isServerWide, rangeTexts, onBackToNow }: BackupHistoryTimelineProps) {
    const { zoom, stepInMs, asyncTimeline } = state;
    const [selectedRun, setSelectedRun] = useState<BackupRunLocation>(null);

    const loaded = asyncTimeline.result;
    const groups = useMemo(
        () => (loaded ? mapToTimelineGroups(loaded.timeline, loaded.range, loaded.stepInMs, isServerWide) : []),
        [loaded, isServerWide]
    );
    const collapse = useTimelineCollapse(groups);
    const isReloading = loaded != null && asyncTimeline.loading;
    const canZoomIn = stepInMs > MIN_TIMELINE_STEP_IN_MS;

    const backToNow = () => {
        zoom.reset();
        onBackToNow();
    };

    const zoomInto = (selectedRange: TimeRange) => {
        const target = intersectRanges(snapRangeToStep(selectedRange, stepInMs), zoom.range);
        const isWholeRange = target.start <= zoom.range.start && target.end >= zoom.range.end;
        if (!isWholeRange) {
            zoom.zoomIn(target);
        }
    };

    const openCell = (cell: BackupTimelineCell) => {
        if (cell.count > 1 && canZoomIn) {
            zoom.zoomIn(cell.bucketRange);
        } else {
            setSelectedRun(getRunLocation(cell.row, cell.bucket));
        }
    };

    return (
        <TimelinePanel
            className="backup-history-timeline"
            isLoading={asyncTimeline.loading}
            isReloading={isReloading}
            header={
                <>
                    <TimelineBreadcrumb
                        fullRangeLabel={rangeTexts.timespanTitle}
                        zoomedRangeLabel={rangeTexts.zoomedRangeTitle}
                        onReset={backToNow}
                    />
                    <TimelineNavigation
                        zoom={zoom}
                        collapse={collapse}
                        canZoomIn={canZoomIn}
                        onZoomIn={() => zoomInto(getLaterHalf(zoom.range))}
                    />
                </>
            }
        >
            {asyncTimeline.status === "error" && <LoadError refresh={asyncTimeline.execute} />}
            {!loaded && asyncTimeline.status !== "error" && <LoadingView />}
            {loaded &&
                (groups.length === 0 ? (
                    <EmptySet className="my-3">{rangeTexts.emptyText}</EmptySet>
                ) : (
                    <Timeline
                        groups={groups}
                        range={loaded.range}
                        legend={TIMELINE_LEGEND}
                        collapse={collapse}
                        renderCellDetails={(cell) => <BackupCellTooltip cell={cell} canZoomIn={canZoomIn} />}
                        onCellClick={openCell}
                        onRangeSelect={canZoomIn ? zoomInto : undefined}
                    />
                ))}
            {selectedRun && (
                <BackupRunAtLocationModal
                    location={selectedRun}
                    isServerWide={isServerWide}
                    onClose={() => setSelectedRun(null)}
                />
            )}
        </TimelinePanel>
    );
}

function BackupCellTooltip({ cell, canZoomIn }: { cell: BackupTimelineCell; canZoomIn: boolean }) {
    const statusCounts = getStatusCounts(cell.bucket.ByStatus);

    if (cell.count === 1) {
        return (
            <div className="backup-run-tooltip">
                <div className="fw-semibold text-truncate">{cell.taskLabel}</div>
                <div>{getStatusInfo(statusCounts[0].status).label}</div>
                <div>Started: {formatTimelineDate(cell.bucket.FirstRunAt)}</div>
                <div>Duration: {formatDurationInMs(cell.bucket.MaxDurationInMs)}</div>
                <div className="text-muted mt-1">Click to see the details</div>
            </div>
        );
    }

    return (
        <div className="backup-run-tooltip">
            <div className="fw-semibold text-truncate">{cell.taskLabel}</div>
            <div>{formatTimelineRange(cell.bucketRange)}</div>
            <div>{cell.count.toLocaleString()} backups:</div>
            <ul className="backup-run-tooltip-counts">
                {statusCounts.map(({ status, count }) => (
                    <li key={status}>
                        {count.toLocaleString()} {getStatusInfo(status).label.toLowerCase()}
                    </li>
                ))}
            </ul>
            <div>Longest: {formatDurationInMs(cell.bucket.MaxDurationInMs)}</div>
            <div className="text-muted mt-1">
                {canZoomIn ? "Click to zoom in" : "Click to see the details of the first one"}
            </div>
        </div>
    );
}
