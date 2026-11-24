import { useMemo, useState } from "react";
import moment from "moment";
import Button from "react-bootstrap/Button";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import Collapse from "react-bootstrap/Collapse";
import useBoolean from "components/hooks/useBoolean";
import {
    RichPanel,
    RichPanelActions,
    RichPanelDetails,
    RichPanelHeader,
    RichPanelInfo,
    RichPanelName,
} from "components/common/RichPanel";
import SegmentedControl, { SegmentedControlItem } from "components/common/SegmentedControl";
import { Icon } from "components/common/Icon";
import { EmptySet } from "components/common/EmptySet";
import { Timeline } from "components/common/timeline/Timeline";
import { TimeRange } from "components/common/timeline/timelineUtils";
import { BackupRunDetailsModal } from "./BackupRunDetailsModal";
import {
    BackupRunReference,
    formatDuration,
    formatShortDate,
    getKindLabel,
    getRunReference,
    getStatus,
    getStatusInfo,
    getTaskName,
    getTimespanStart,
    mapToTimelineGroups,
    TIMELINE_LEGEND,
} from "./backupHistoryUtils";
import BackupHistoryRun = Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryRun;

type TimelineScale = "hours" | "days";

const SCALE_ITEMS: SegmentedControlItem<TimelineScale>[] = [
    { value: "hours", label: "Hours" },
    { value: "days", label: "Days" },
];

const RANGE_DATE_FORMAT = "MMM D, HH:mm";

interface BackupHistoryTimelineProps {
    runs: BackupHistoryRun[];
    now: Date;
    timespanInDays: number;
    onBackToNow: () => void;
}

export function BackupHistoryTimeline({ runs, now, timespanInDays, onBackToNow }: BackupHistoryTimelineProps) {
    const [scale, setScale] = useState<TimelineScale>("hours");
    const [requestedDaysBack, setDaysBack] = useState(0);
    const [selectedRun, setSelectedRun] = useState<BackupRunReference>(null);
    const { value: isExpanded, toggle: toggleIsExpanded } = useBoolean(true);
    const toggleLabel = isExpanded ? "Hide the timeline" : "Show the timeline";

    const daysBack = Math.min(requestedDaysBack, timespanInDays - 1);
    const isHoursScale = scale === "hours";

    const groups = useMemo(() => mapToTimelineGroups(runs), [runs]);
    const range = useMemo(
        () => (isHoursScale ? getDayRange(now, daysBack) : getTimespanRange(now, timespanInDays)),
        [isHoursScale, now, daysBack, timespanInDays]
    );
    const rangeTexts = getRangeTexts(range, isHoursScale, daysBack, timespanInDays);

    const backToNow = () => {
        setDaysBack(0);
        onBackToNow();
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
                    {isExpanded && (
                        <SegmentedControl<TimelineScale> items={SCALE_ITEMS} selected={scale} onSelect={setScale} />
                    )}
                    {isExpanded && isHoursScale && (
                        <ButtonGroup>
                            <Button
                                variant="secondary"
                                title="Previous 24 hours"
                                aria-label="Previous 24 hours"
                                disabled={daysBack >= timespanInDays - 1}
                                onClick={() => setDaysBack(daysBack + 1)}
                            >
                                <Icon icon="chevron-left" margin="m-0" />
                            </Button>
                            <Button
                                variant="secondary"
                                title="Next 24 hours"
                                aria-label="Next 24 hours"
                                disabled={daysBack === 0}
                                onClick={() => setDaysBack(daysBack - 1)}
                            >
                                <Icon icon="chevron-right" margin="m-0" />
                            </Button>
                        </ButtonGroup>
                    )}
                    <Button variant="secondary" onClick={backToNow} title="Load the latest backups">
                        <Icon icon="refresh" />
                        Back to now
                    </Button>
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
                        {groups.length === 0 ? (
                            <EmptySet>{rangeTexts.emptyText}</EmptySet>
                        ) : (
                            <Timeline
                                groups={groups}
                                range={range}
                                now={now}
                                legend={TIMELINE_LEGEND}
                                renderItemDetails={(item) => <BackupRunTooltip run={item.run} />}
                                onItemClick={(item) => setSelectedRun(getRunReference(item.run))}
                            />
                        )}
                    </RichPanelDetails>
                </div>
            </Collapse>
            {selectedRun && <BackupRunDetailsModal run={selectedRun} onClose={() => setSelectedRun(null)} />}
        </RichPanel>
    );
}

function BackupRunTooltip({ run }: { run: BackupHistoryRun }) {
    return (
        <div className="backup-run-tooltip">
            <div className="fw-semibold text-truncate">{getTaskName(run)}</div>
            <div>
                {getKindLabel(run)}, {getStatusInfo(getStatus(run)).label.toLowerCase()}
            </div>
            <div>Started: {formatShortDate(run)}</div>
            <div>Duration: {formatDuration(run)}</div>
            {run.Error && <div className="backup-run-tooltip-error">{run.Error}</div>}
            <div className="text-muted mt-1">Click to see the details</div>
        </div>
    );
}

function getDayRange(now: Date, daysBack: number): TimeRange {
    const end = moment(now).subtract(daysBack, "days");
    return { start: end.clone().subtract(1, "day").toDate(), end: end.toDate() };
}

function getTimespanRange(now: Date, timespanInDays: number): TimeRange {
    return { start: getTimespanStart(now, timespanInDays), end: now };
}

function getRangeTexts({ start, end }: TimeRange, isHoursScale: boolean, daysBack: number, timespanInDays: number) {
    if (!isHoursScale) {
        return {
            title: `Last ${timespanInDays} days`,
            emptyText: `No backups found in the last ${timespanInDays} days`,
        };
    }

    if (daysBack === 0) {
        return { title: "Last 24 hours", emptyText: "No backups found in the last 24 hours" };
    }

    const formattedStart = moment(start).format(RANGE_DATE_FORMAT);
    const formattedEnd = moment(end).format(RANGE_DATE_FORMAT);

    return {
        title: `${formattedStart} - ${formattedEnd}`,
        emptyText: `No backups found between ${formattedStart} and ${formattedEnd}`,
    };
}
