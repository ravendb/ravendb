import { useMemo, useState } from "react";
import Button from "react-bootstrap/Button";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import Collapse from "react-bootstrap/Collapse";
import classNames from "classnames";
import useBoolean from "components/hooks/useBoolean";
import {
    RichPanel,
    RichPanelActions,
    RichPanelDetails,
    RichPanelHeader,
    RichPanelInfo,
    RichPanelName,
} from "components/common/RichPanel";
import { Icon } from "components/common/Icon";
import { EmptySet } from "components/common/EmptySet";
import { LoadError } from "components/common/LoadError";
import { LoadingView } from "components/common/LoadingView";
import { Timeline } from "components/common/timeline/Timeline";
import {
    formatTimelineDate,
    formatTimelineRange,
    intersectRanges,
    MIN_TIMELINE_STEP_IN_MS,
    snapRangeToStep,
    TimeRange,
} from "components/common/timeline/timelineUtils";
import { BackupRunDetailsModal } from "./BackupRunDetailsModal";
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
    now: Date;
    rangeTexts: RangeTexts;
    onBackToNow: () => void;
}

export function BackupHistoryTimeline({
    state,
    isServerWide,
    now,
    rangeTexts,
    onBackToNow,
}: BackupHistoryTimelineProps) {
    const { containerRef, zoom, asyncTimeline } = state;
    const [selectedRun, setSelectedRun] = useState<BackupRunLocation>(null);
    const { value: isExpanded, toggle: toggleIsExpanded } = useBoolean(true);
    const toggleLabel = isExpanded ? "Hide the timeline" : "Show the timeline";

    const loaded = asyncTimeline.result;
    const groups = useMemo(
        () => (loaded ? mapToTimelineGroups(loaded.timeline, loaded.range, loaded.stepInMs, isServerWide) : []),
        [loaded, isServerWide]
    );
    const isReloading = loaded != null && asyncTimeline.loading;
    const canZoomIn = loaded?.stepInMs > MIN_TIMELINE_STEP_IN_MS;

    const backToNow = () => {
        zoom.reset();
        onBackToNow();
    };

    const zoomInto = (selectedRange: TimeRange) => {
        const target = intersectRanges(snapRangeToStep(selectedRange, loaded.stepInMs), loaded.range);
        const isWholeRange = target.start <= loaded.range.start && target.end >= loaded.range.end;
        if (!isWholeRange) {
            zoom.zoomIn(target);
        }
    };

    const openCell = (cell: BackupTimelineCell) => {
        if (cell.count > 1 && canZoomIn) {
            zoom.zoomIn(cell);
        } else {
            setSelectedRun(getRunLocation(cell.row, cell.bucket));
        }
    };

    return (
        <RichPanel className="flex-shrink-0">
            <RichPanelHeader>
                <RichPanelInfo>
                    <RichPanelName>
                        Timeline
                        <span className="backup-history-range-label">{rangeTexts.title}</span>
                    </RichPanelName>
                </RichPanelInfo>
                <RichPanelActions>
                    {isExpanded && zoom.isZoomed && (
                        <>
                            <Button variant="secondary" onClick={zoom.zoomOut}>
                                <Icon icon="minus" />
                                Zoom out
                            </Button>
                            <ButtonGroup>
                                <Button
                                    variant="secondary"
                                    title="Show earlier backups"
                                    aria-label="Show earlier backups"
                                    disabled={!zoom.canPanBack}
                                    onClick={zoom.panBack}
                                >
                                    <Icon icon="chevron-left" margin="m-0" />
                                </Button>
                                <Button
                                    variant="secondary"
                                    title="Show later backups"
                                    aria-label="Show later backups"
                                    disabled={!zoom.canPanForward}
                                    onClick={zoom.panForward}
                                >
                                    <Icon icon="chevron-right" margin="m-0" />
                                </Button>
                            </ButtonGroup>
                            <Button variant="secondary" onClick={backToNow} title="Show the latest backups">
                                <Icon icon="clock" />
                                Back to now
                            </Button>
                        </>
                    )}
                    <Button
                        variant="secondary"
                        title={toggleLabel}
                        aria-label={toggleLabel}
                        aria-expanded={isExpanded}
                        onClick={toggleIsExpanded}
                    >
                        <Icon icon={isExpanded ? "chevron-up" : "chevron-down"} margin="m-0" />
                    </Button>
                </RichPanelActions>
            </RichPanelHeader>
            <Collapse in={isExpanded}>
                <div>
                    <RichPanelDetails className="d-block p-3">
                        <div
                            ref={containerRef}
                            className={classNames({ "backup-history-reloading": isReloading })}
                            aria-busy={asyncTimeline.loading}
                        >
                            {asyncTimeline.status === "error" && <LoadError refresh={asyncTimeline.execute} />}
                            {!loaded && asyncTimeline.status !== "error" && <LoadingView />}
                            {loaded &&
                                (groups.length === 0 ? (
                                    <EmptySet>{rangeTexts.emptyText}</EmptySet>
                                ) : (
                                    <Timeline
                                        groups={groups}
                                        range={loaded.range}
                                        now={now}
                                        legend={TIMELINE_LEGEND}
                                        renderCellDetails={(cell) => (
                                            <BackupCellTooltip cell={cell} canZoomIn={canZoomIn} />
                                        )}
                                        onCellClick={openCell}
                                        onRangeSelect={canZoomIn ? zoomInto : undefined}
                                    />
                                ))}
                        </div>
                    </RichPanelDetails>
                </div>
            </Collapse>
            {selectedRun && (
                <BackupRunDetailsModal
                    location={selectedRun}
                    isServerWide={isServerWide}
                    onClose={() => setSelectedRun(null)}
                />
            )}
        </RichPanel>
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
            <div>{formatTimelineRange(cell)}</div>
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
