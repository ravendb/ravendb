import "./Timeline.scss";
import {
    ButtonHTMLAttributes,
    CSSProperties,
    HTMLAttributes,
    KeyboardEvent,
    ReactNode,
    useMemo,
    useRef,
    useState,
} from "react";
import classNames from "classnames";
import Overlay from "react-bootstrap/Overlay";
import Tooltip from "react-bootstrap/Tooltip";
import genUtils from "common/generalUtils";
import { Icon } from "components/common/Icon";
import IconName from "typings/server/icons";
import {
    createTimelineScale,
    formatTimelineRange,
    getTimelineTicks,
    isInRange,
    TIMELINE_LABEL_WIDTH_IN_PX,
    TimeRange,
} from "./timelineUtils";

export type TimelineItemColor = "success" | "danger" | "secondary" | "orange" | "info";

export interface TimelineCell extends TimeRange {
    id: string;
    color: TimelineItemColor;
    isHatched?: boolean;
    label: string;
}

export interface TimelineOverlap extends TimeRange {
    id: string;
    durationInMs: number;
    names: string[];
}

export interface TimelineRow<T extends TimelineCell = TimelineCell> {
    id: string;
    title: string;
    subtitle?: string;
    cells: T[];
}

export interface TimelineGroup<T extends TimelineCell = TimelineCell> {
    id: string;
    title: string;
    icon?: IconName;
    rows: TimelineRow<T>[];
    overlaps: TimelineOverlap[];
}

export interface TimelineLegendItem {
    label: string;
    color?: TimelineItemColor;
    isHatched?: boolean;
}

interface TimelineProps<T extends TimelineCell> {
    groups: TimelineGroup<T>[];
    range: TimeRange;
    now?: Date;
    legend: TimelineLegendItem[];
    renderCellDetails: (cell: T) => ReactNode;
    onCellClick?: (cell: T) => void;
}

const MAX_OVERLAP_NAMES_IN_TOOLTIP = 5;

const NOW_LABEL_CLEARANCE_IN_PERCENT = 6;

const TIMELINE_STYLE: CSSProperties & Record<"--timeline-label-width", string> = {
    "--timeline-label-width": `${TIMELINE_LABEL_WIDTH_IN_PX}px`,
};

type TimelineScale = ReturnType<typeof createTimelineScale>;

type TooltipHandlers = Pick<HTMLAttributes<HTMLElement>, "onMouseEnter" | "onFocus" | "onMouseLeave" | "onBlur">;

type GetTooltipHandlers = (renderContent: () => ReactNode) => TooltipHandlers;

interface ActiveTooltip {
    overlayKey: number;
    target: HTMLElement;
    content: ReactNode;
    groups: TimelineGroup[];
}

export function Timeline<T extends TimelineCell>({
    groups,
    range,
    now,
    legend,
    renderCellDetails,
    onCellClick,
}: TimelineProps<T>) {
    const [activeTooltip, setActiveTooltip] = useState<ActiveTooltip>(null);
    const shownTooltipsCount = useRef(0);

    const scale = useMemo(() => createTimelineScale(range), [range]);
    const ticks = useMemo(() => getTimelineTicks(range), [range]);
    const nowPosition = now && isInRange({ start: now, end: now }, range) ? scale(now) : null;
    const tickLabels = ticks.filter(
        (tick) => nowPosition == null || Math.abs(tick.position - nowPosition) > NOW_LABEL_CLEARANCE_IN_PERCENT
    );

    // Each target gets a new Overlay: moving an open Popper to another target clears its position
    // for a frame, so the tooltip drops to the end of the page and makes it scroll.
    const showTooltip = (target: HTMLElement, content: ReactNode) => {
        shownTooltipsCount.current += 1;
        setActiveTooltip({ overlayKey: shownTooltipsCount.current, target, content, groups });
    };

    const visibleTooltip = activeTooltip?.groups === groups ? activeTooltip : null;

    const getTooltipHandlers: GetTooltipHandlers = (renderContent) => ({
        onMouseEnter: (e) => showTooltip(e.currentTarget, renderContent()),
        onFocus: (e) => showTooltip(e.currentTarget, renderContent()),
        onMouseLeave: () => setActiveTooltip(null),
        onBlur: () => setActiveTooltip(null),
    });

    return (
        <div className="timeline" style={TIMELINE_STYLE}>
            <div className="timeline-row timeline-axis-row">
                <div />
                <div className="timeline-axis">
                    {tickLabels.map((tick) => (
                        <span key={tick.date.getTime()} className="timeline-tick" style={{ left: `${tick.position}%` }}>
                            {tick.label}
                        </span>
                    ))}
                    {nowPosition != null && (
                        <span className="timeline-now-label" style={{ left: `${nowPosition}%` }}>
                            Now
                        </span>
                    )}
                </div>
            </div>
            <div className="timeline-body">
                <div className="timeline-plot timeline-grid" aria-hidden>
                    {ticks.map((tick) => (
                        <span
                            key={tick.date.getTime()}
                            className="timeline-grid-line"
                            style={{ left: `${tick.position}%` }}
                        />
                    ))}
                </div>
                {groups.map((group) => (
                    <TimelineGroupRows
                        key={group.id}
                        group={group}
                        range={range}
                        scale={scale}
                        getTooltipHandlers={getTooltipHandlers}
                        renderCellDetails={renderCellDetails}
                        onCellClick={onCellClick}
                    />
                ))}
                {nowPosition != null && (
                    <div className="timeline-plot timeline-now" aria-hidden>
                        <span className="timeline-now-line" style={{ left: `${nowPosition}%` }} />
                    </div>
                )}
            </div>
            <TimelineLegend items={legend} />
            {visibleTooltip && (
                <Overlay key={visibleTooltip.overlayKey} target={visibleTooltip.target} show placement="top">
                    {(props) => (
                        <Tooltip {...props} className="timeline-tooltip">
                            {visibleTooltip.content}
                        </Tooltip>
                    )}
                </Overlay>
            )}
        </div>
    );
}

interface TimelineGroupRowsProps<T extends TimelineCell> {
    group: TimelineGroup<T>;
    range: TimeRange;
    scale: TimelineScale;
    getTooltipHandlers: GetTooltipHandlers;
    renderCellDetails: (cell: T) => ReactNode;
    onCellClick?: (cell: T) => void;
}

function TimelineGroupRows<T extends TimelineCell>({
    group,
    range,
    scale,
    getTooltipHandlers,
    renderCellDetails,
    onCellClick,
}: TimelineGroupRowsProps<T>) {
    return (
        <div role="group" aria-label={group.title} className="timeline-group">
            <div className="timeline-row timeline-group-row">
                <div className="timeline-label" title={group.title}>
                    {group.icon && <Icon icon={group.icon} />}
                    {group.title}
                </div>
                <div className="timeline-lane">
                    <TimelineTrack
                        label={`${group.title} overlaps`}
                        items={group.overlaps.filter((overlap) => isInRange(overlap, range))}
                        scale={scale}
                        getButtonProps={(overlap) => ({
                            className: "timeline-cell timeline-overlap",
                            "aria-label": getOverlapLabel(overlap),
                            ...getTooltipHandlers(() => <OverlapDetails overlap={overlap} />),
                        })}
                    />
                </div>
            </div>
            {group.rows.map((row) => (
                <div key={row.id} className="timeline-row">
                    <div className="timeline-label" title={row.title}>
                        <div className="timeline-label-title">{row.title}</div>
                        {row.subtitle && <div className="timeline-label-subtitle">{row.subtitle}</div>}
                    </div>
                    <div className="timeline-lane">
                        <TimelineTrack
                            label={row.title}
                            items={row.cells.filter((cell) => isInRange(cell, range))}
                            scale={scale}
                            getButtonProps={(cell) => ({
                                className: classNames("timeline-cell", `timeline-cell-${cell.color}`, {
                                    "timeline-cell-hatched": cell.isHatched,
                                    "timeline-cell-clickable": onCellClick,
                                }),
                                "aria-label": cell.label,
                                onClick: onCellClick ? () => onCellClick(cell) : undefined,
                                ...getTooltipHandlers(() => renderCellDetails(cell)),
                            })}
                        />
                    </div>
                </div>
            ))}
        </div>
    );
}

interface TimelineTrackProps<T extends TimeRange & { id: string }> {
    label: string;
    items: T[];
    scale: TimelineScale;
    getButtonProps: (item: T) => ButtonHTMLAttributes<HTMLButtonElement>;
}

function TimelineTrack<T extends TimeRange & { id: string }>({
    label,
    items,
    scale,
    getButtonProps,
}: TimelineTrackProps<T>) {
    const [focusedIndex, setFocusedIndex] = useState(0);
    const tabbableIndex = Math.min(focusedIndex, items.length - 1);

    const moveFocus = (e: KeyboardEvent<HTMLDivElement>) => {
        const nextIndex = getNextFocusedIndex(e.key, tabbableIndex, items.length);
        if (nextIndex == null) {
            return;
        }

        e.preventDefault();
        e.currentTarget.querySelectorAll("button")[nextIndex]?.focus();
    };

    if (items.length === 0) {
        return <div className="timeline-lane-track" />;
    }

    return (
        <div className="timeline-lane-track" role="toolbar" aria-label={label} onKeyDown={moveFocus}>
            {items.map((item, index) => {
                const { onFocus, ...buttonProps } = getButtonProps(item);

                return (
                    <button
                        key={item.id}
                        type="button"
                        style={getCellStyle(item, scale)}
                        tabIndex={index === tabbableIndex ? 0 : -1}
                        onFocus={(e) => {
                            setFocusedIndex(index);
                            onFocus?.(e);
                        }}
                        {...buttonProps}
                    />
                );
            })}
        </div>
    );
}

function getNextFocusedIndex(key: string, index: number, itemsCount: number): number | null {
    switch (key) {
        case "ArrowLeft":
            return Math.max(index - 1, 0);
        case "ArrowRight":
            return Math.min(index + 1, itemsCount - 1);
        case "Home":
            return 0;
        case "End":
            return itemsCount - 1;
        default:
            return null;
    }
}

function getCellStyle({ start, end }: TimeRange, scale: TimelineScale): CSSProperties {
    const left = scale(start);

    return {
        left: `${left}%`,
        width: `max(calc(${scale(end) - left}% - var(--timeline-cell-gap)), var(--timeline-cell-min-width))`,
    };
}

function getOverlapLabel(overlap: TimelineOverlap) {
    return `Overlap, ${formatTimelineRange(overlap)}: ${overlap.names.join(", ")}`;
}

function OverlapDetails({ overlap }: { overlap: TimelineOverlap }) {
    const hiddenNamesCount = overlap.names.length - MAX_OVERLAP_NAMES_IN_TOOLTIP;

    return (
        <div className="text-start">
            <div className="fw-semibold">Overlap</div>
            <div>{formatTimelineRange(overlap)}</div>
            <div>Ran at the same time for {genUtils.formatMillis(overlap.durationInMs)}:</div>
            <ul className="timeline-overlap-items">
                {overlap.names.slice(0, MAX_OVERLAP_NAMES_IN_TOOLTIP).map((name) => (
                    <li key={name}>{name}</li>
                ))}
                {hiddenNamesCount > 0 && <li>and {hiddenNamesCount.toLocaleString()} more</li>}
            </ul>
        </div>
    );
}

function TimelineLegend({ items }: { items: TimelineLegendItem[] }) {
    return (
        <ul className="timeline-legend">
            {items.map((item) => (
                <li key={item.label}>
                    <LegendSwatch item={item} />
                    {item.label}
                </li>
            ))}
            <li>
                <span className="timeline-legend-swatch timeline-overlap" />
                Overlap
            </li>
        </ul>
    );
}

function LegendSwatch({ item }: { item: TimelineLegendItem }) {
    return (
        <span
            className={classNames("timeline-legend-swatch", {
                [`timeline-cell-${item.color}`]: item.color,
                "timeline-cell-hatched": item.isHatched,
            })}
        />
    );
}
