import "./Timeline.scss";
import { CSSProperties, HTMLAttributes, ReactNode, useMemo, useState } from "react";
import classNames from "classnames";
import Overlay from "react-bootstrap/Overlay";
import Tooltip from "react-bootstrap/Tooltip";
import genUtils from "common/generalUtils";
import { Icon } from "components/common/Icon";
import IconName from "typings/server/icons";
import {
    createTimelineScale,
    findOverlaps,
    formatTimelineDate,
    getTimelineTicks,
    isInRange,
    TimelineOverlap,
    TimeRange,
} from "./timelineUtils";

export type TimelineItemColor = "success" | "danger" | "secondary" | "orange" | "info";

export interface TimelineItem extends TimeRange {
    id: string;
    color: TimelineItemColor;
    isHatched?: boolean;
    label: string;
}

export interface TimelineRow<T extends TimelineItem = TimelineItem> {
    id: string;
    title: string;
    subtitle?: string;
    items: T[];
}

export interface TimelineGroup<T extends TimelineItem = TimelineItem> {
    id: string;
    title: string;
    icon?: IconName;
    rows: TimelineRow<T>[];
}

export interface TimelineLegendItem {
    label: string;
    color?: TimelineItemColor;
    isHatched?: boolean;
}

interface TimelineProps<T extends TimelineItem> {
    groups: TimelineGroup<T>[];
    range: TimeRange;
    now?: Date;
    legend: TimelineLegendItem[];
    renderItemDetails: (item: T) => ReactNode;
    onItemClick?: (item: T) => void;
}

const MAX_OVERLAP_ITEMS_IN_TOOLTIP = 5;

const NOW_LABEL_CLEARANCE_IN_PERCENT = 6;

type TimelineScale = ReturnType<typeof createTimelineScale>;

type TooltipHandlers = Pick<HTMLAttributes<HTMLElement>, "onMouseEnter" | "onFocus" | "onMouseLeave" | "onBlur">;

type GetTooltipHandlers = (renderContent: () => ReactNode) => TooltipHandlers;

interface ActiveTooltip {
    target: HTMLElement;
    content: ReactNode;
}

export function Timeline<T extends TimelineItem>({
    groups,
    range,
    now,
    legend,
    renderItemDetails,
    onItemClick,
}: TimelineProps<T>) {
    const [activeTooltip, setActiveTooltip] = useState<ActiveTooltip>(null);

    const scale = useMemo(() => createTimelineScale(range), [range]);
    const ticks = useMemo(() => getTimelineTicks(range), [range]);
    const nowPosition = now && isInRange({ start: now, end: now }, range) ? scale(now) : null;
    const tickLabels = ticks.filter(
        (tick) => nowPosition == null || Math.abs(tick.position - nowPosition) > NOW_LABEL_CLEARANCE_IN_PERCENT
    );

    const getTooltipHandlers: GetTooltipHandlers = (renderContent) => ({
        onMouseEnter: (e) => setActiveTooltip({ target: e.currentTarget, content: renderContent() }),
        onFocus: (e) => setActiveTooltip({ target: e.currentTarget, content: renderContent() }),
        onMouseLeave: () => setActiveTooltip(null),
        onBlur: () => setActiveTooltip(null),
    });

    return (
        <div className="timeline">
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
                        renderItemDetails={renderItemDetails}
                        onItemClick={onItemClick}
                    />
                ))}
                {nowPosition != null && (
                    <div className="timeline-plot timeline-now" aria-hidden>
                        <span className="timeline-now-line" style={{ left: `${nowPosition}%` }} />
                    </div>
                )}
            </div>
            <TimelineLegend items={legend} />
            {activeTooltip && (
                <Overlay target={activeTooltip.target} show placement="top">
                    {(props) => (
                        <Tooltip {...props} className="timeline-tooltip">
                            {activeTooltip.content}
                        </Tooltip>
                    )}
                </Overlay>
            )}
        </div>
    );
}

interface TimelineGroupRowsProps<T extends TimelineItem> {
    group: TimelineGroup<T>;
    range: TimeRange;
    scale: TimelineScale;
    getTooltipHandlers: GetTooltipHandlers;
    renderItemDetails: (item: T) => ReactNode;
    onItemClick?: (item: T) => void;
}

function TimelineGroupRows<T extends TimelineItem>({
    group,
    range,
    scale,
    getTooltipHandlers,
    renderItemDetails,
    onItemClick,
}: TimelineGroupRowsProps<T>) {
    const overlaps = useMemo(() => findOverlaps(group.rows.flatMap((row) => row.items)), [group.rows]);
    const visibleOverlaps = overlaps.filter((overlap) => isInRange(overlap, range));

    return (
        <div role="group" aria-label={group.title} className="timeline-group">
            <div className="timeline-row timeline-group-row">
                <div className="timeline-label" title={group.title}>
                    {group.icon && <Icon icon={group.icon} />}
                    {group.title}
                </div>
                <div className="timeline-lane">
                    <div className="timeline-lane-track">
                        {visibleOverlaps.map((overlap) => (
                            <button
                                key={overlap.start.getTime()}
                                type="button"
                                className="timeline-bar timeline-overlap"
                                style={getBarStyle(overlap, scale)}
                                aria-label={getOverlapLabel(overlap)}
                                {...getTooltipHandlers(() => <OverlapDetails overlap={overlap} />)}
                            />
                        ))}
                    </div>
                </div>
            </div>
            {group.rows.map((row) => (
                <div key={row.id} className="timeline-row">
                    <div className="timeline-label" title={row.title}>
                        <div className="timeline-label-title">{row.title}</div>
                        {row.subtitle && <div className="timeline-label-subtitle">{row.subtitle}</div>}
                    </div>
                    <div className="timeline-lane">
                        <div className="timeline-lane-track">
                            {row.items
                                .filter((item) => isInRange(item, range))
                                .map((item) => (
                                    <button
                                        key={item.id}
                                        type="button"
                                        className={classNames("timeline-bar", `timeline-bar-${item.color}`, {
                                            "timeline-bar-hatched": item.isHatched,
                                            "timeline-bar-clickable": onItemClick,
                                        })}
                                        style={getBarStyle(item, scale)}
                                        aria-label={item.label}
                                        onClick={onItemClick ? () => onItemClick(item) : undefined}
                                        {...getTooltipHandlers(() => renderItemDetails(item))}
                                    />
                                ))}
                        </div>
                    </div>
                </div>
            ))}
        </div>
    );
}

function getBarStyle({ start, end }: TimeRange, scale: TimelineScale): CSSProperties {
    const left = scale(start);
    const width = `max(${scale(end) - left}%, var(--timeline-bar-min-width))`;

    return {
        left: `min(${left}%, 100% - ${width})`,
        width,
    };
}

function getOverlapLabel(overlap: TimelineOverlap<TimelineItem>) {
    return `Overlap from ${formatTimelineDate(overlap.start)} to ${formatTimelineDate(overlap.end)}: ${overlap.items.map((item) => item.label).join("; ")}`;
}

function OverlapDetails({ overlap }: { overlap: TimelineOverlap<TimelineItem> }) {
    const duration = genUtils.formatMillis(overlap.end.getTime() - overlap.start.getTime());
    const hiddenItemsCount = overlap.items.length - MAX_OVERLAP_ITEMS_IN_TOOLTIP;

    return (
        <div className="text-start">
            <div className="fw-semibold">
                Overlap at {formatTimelineDate(overlap.start)} ({duration})
            </div>
            <ul className="timeline-overlap-items">
                {overlap.items.slice(0, MAX_OVERLAP_ITEMS_IN_TOOLTIP).map((item) => (
                    <li key={item.id}>{item.label}</li>
                ))}
                {hiddenItemsCount > 0 && <li>and {hiddenItemsCount.toLocaleString()} more</li>}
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
                [`timeline-bar-${item.color}`]: item.color,
                "timeline-bar-hatched": item.isHatched,
            })}
        />
    );
}
