import "./Timeline.scss";
import {
    ButtonHTMLAttributes,
    CSSProperties,
    HTMLAttributes,
    KeyboardEvent,
    MouseEvent,
    PointerEvent,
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
import { ThemeColor } from "components/models/common";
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
    isGrouped?: boolean;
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
    iconColor?: ThemeColor;
    rows: TimelineRow<T>[];
    overlaps: TimelineOverlap[];
}

export interface TimelineLegendItem {
    label: string;
    color?: TimelineItemColor;
    isHatched?: boolean;
    isGrouped?: boolean;
}

interface TimelineProps<T extends TimelineCell> {
    groups: TimelineGroup<T>[];
    range: TimeRange;
    legend: TimelineLegendItem[];
    renderCellDetails: (cell: T) => ReactNode;
    onCellClick?: (cell: T) => void;
    onRangeSelect?: (range: TimeRange) => void;
}

const MAX_OVERLAP_NAMES_IN_TOOLTIP = 5;

const MIN_SELECTION_WIDTH_IN_PX = 4;

const TIMELINE_STYLE: CSSProperties & Record<"--timeline-label-width", string> = {
    "--timeline-label-width": `${TIMELINE_LABEL_WIDTH_IN_PX}px`,
};

type TimelineScale = ReturnType<typeof createTimelineScale>;

type TooltipHandlers = Pick<HTMLAttributes<HTMLElement>, "onMouseEnter" | "onFocus" | "onMouseLeave" | "onBlur">;

type GetTooltipHandlers = (renderContent: () => ReactNode) => TooltipHandlers;

interface SelectionStart {
    pointerId: number;
    startClientX: number;
    startPosition: number;
}

interface RangeSelection extends SelectionStart {
    currentPosition: number;
}

interface ActiveTooltip {
    overlayKey: number;
    target: HTMLElement;
    content: ReactNode;
    groups: TimelineGroup[];
}

export function Timeline<T extends TimelineCell>({
    groups,
    range,
    legend,
    renderCellDetails,
    onCellClick,
    onRangeSelect,
}: TimelineProps<T>) {
    const [activeTooltip, setActiveTooltip] = useState<ActiveTooltip>(null);
    const shownTooltipsCount = useRef(0);
    const plotRef = useRef<HTMLDivElement>(null);
    const pendingSelection = useRef<SelectionStart>(null);
    const [selection, setSelection] = useState<RangeSelection>(null);
    const isClickAfterSelection = useRef(false);

    const scale = useMemo(() => createTimelineScale(range), [range]);
    const ticks = useMemo(() => getTimelineTicks(range), [range]);

    // Each target gets a new Overlay: moving an open Popper to another target clears its position
    // for a frame, so the tooltip drops to the end of the page and makes it scroll.
    const showTooltip = (target: HTMLElement, content: ReactNode) => {
        if (selection) {
            return;
        }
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

    const getPlotPosition = (clientX: number) => {
        const { left, width } = plotRef.current.getBoundingClientRect();
        return width > 0 ? Math.min(Math.max(((clientX - left) / width) * 100, 0), 100) : 0;
    };

    const startSelection = (e: PointerEvent<HTMLDivElement>) => {
        isClickAfterSelection.current = false;
        pendingSelection.current = null;
        if (!onRangeSelect || e.button !== 0 || e.pointerType === "touch") {
            return;
        }

        const { left, right } = plotRef.current.getBoundingClientRect();
        if (e.clientX < left || e.clientX > right) {
            return;
        }

        pendingSelection.current = {
            pointerId: e.pointerId,
            startClientX: e.clientX,
            startPosition: getPlotPosition(e.clientX),
        };
    };

    // The pointer is captured only once the drag starts. Capturing it on pointer down
    // would send the click to the timeline body instead of the clicked cell.
    const moveSelection = (e: PointerEvent<HTMLDivElement>) => {
        if (selection?.pointerId === e.pointerId) {
            setSelection({ ...selection, currentPosition: getPlotPosition(e.clientX) });
            return;
        }

        const pending = pendingSelection.current;
        const isDragStarted =
            pending?.pointerId === e.pointerId &&
            isPrimaryButtonPressed(e) &&
            Math.abs(e.clientX - pending.startClientX) >= MIN_SELECTION_WIDTH_IN_PX;
        if (!isDragStarted) {
            return;
        }

        e.currentTarget.setPointerCapture?.(e.pointerId);
        pendingSelection.current = null;
        setActiveTooltip(null);
        setSelection({ ...pending, currentPosition: getPlotPosition(e.clientX) });
    };

    const endSelection = (e: PointerEvent<HTMLDivElement>) => {
        pendingSelection.current = null;
        if (selection?.pointerId !== e.pointerId) {
            return;
        }

        setSelection(null);
        if (Math.abs(e.clientX - selection.startClientX) < MIN_SELECTION_WIDTH_IN_PX) {
            return;
        }

        isClickAfterSelection.current = true;
        onRangeSelect(getSelectedRange(selection.startPosition, getPlotPosition(e.clientX), scale));
    };

    const ignoreClickAfterSelection = (e: MouseEvent<HTMLDivElement>) => {
        if (isClickAfterSelection.current) {
            isClickAfterSelection.current = false;
            e.stopPropagation();
        }
    };

    return (
        <div className="timeline" style={TIMELINE_STYLE}>
            <div className="timeline-row timeline-axis-row">
                <div />
                <div className="timeline-axis">
                    {ticks.map((tick) => (
                        <span key={tick.date.getTime()} className="timeline-tick" style={{ left: `${tick.position}%` }}>
                            {tick.label}
                        </span>
                    ))}
                </div>
            </div>
            <div
                className={classNames("timeline-body", {
                    "timeline-body-selectable": onRangeSelect,
                    "timeline-body-selecting": selection,
                })}
                onPointerDown={startSelection}
                onPointerMove={moveSelection}
                onPointerUp={endSelection}
                onPointerCancel={() => setSelection(null)}
                onClickCapture={ignoreClickAfterSelection}
            >
                <div ref={plotRef} className="timeline-plot timeline-grid" aria-hidden>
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
                        onOverlapClick={onRangeSelect ? ({ start, end }) => onRangeSelect({ start, end }) : undefined}
                    />
                ))}
                {selection && <SelectionOverlay selection={selection} scale={scale} />}
            </div>
            <TimelineLegend items={legend} hint={onRangeSelect ? "Drag across the timeline to zoom in" : null} />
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
    onOverlapClick?: (overlap: TimelineOverlap) => void;
}

function TimelineGroupRows<T extends TimelineCell>({
    group,
    range,
    scale,
    getTooltipHandlers,
    renderCellDetails,
    onCellClick,
    onOverlapClick,
}: TimelineGroupRowsProps<T>) {
    return (
        <div role="group" aria-label={group.title} className="timeline-group">
            <div className="timeline-row timeline-group-row">
                <div className="timeline-label" title={group.title}>
                    {group.icon && <Icon icon={group.icon} color={group.iconColor} />}
                    {group.title}
                </div>
                <div className="timeline-lane">
                    <TimelineTrack
                        label={`${group.title} overlaps`}
                        items={group.overlaps.filter((overlap) => isInRange(overlap, range))}
                        scale={scale}
                        getButtonProps={(overlap) => ({
                            className: classNames("timeline-cell timeline-overlap", {
                                "timeline-cell-clickable": onOverlapClick,
                            }),
                            "aria-label": getOverlapLabel(overlap),
                            onClick: onOverlapClick ? () => onOverlapClick(overlap) : undefined,
                            ...getTooltipHandlers(() => (
                                <OverlapDetails overlap={overlap} isClickable={onOverlapClick != null} />
                            )),
                        })}
                    />
                </div>
            </div>
            {group.rows.map((row) => (
                <div key={row.id} className="timeline-row">
                    <div className="timeline-label" title={[row.title, row.subtitle].filter(Boolean).join("\n")}>
                        <div className="timeline-label-title">{row.title}</div>
                        {row.subtitle && <div className="timeline-label-subtitle">{row.subtitle}</div>}
                    </div>
                    <div className="timeline-lane">
                        <TimelineTrack
                            label={[row.title, row.subtitle].filter(Boolean).join(", ")}
                            items={row.cells.filter((cell) => isInRange(cell, range))}
                            scale={scale}
                            getButtonProps={(cell) => ({
                                className: classNames("timeline-cell", `timeline-cell-${cell.color}`, {
                                    "timeline-cell-hatched": cell.isHatched,
                                    "timeline-cell-grouped": cell.isGrouped,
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
        left: `min(${left}%, calc(100% - var(--timeline-cell-min-width) - var(--timeline-cell-gap)))`,
        width: `max(calc(${scale(end) - left}% - var(--timeline-cell-gap)), var(--timeline-cell-min-width))`,
    };
}

function isPrimaryButtonPressed(e: PointerEvent) {
    return (e.buttons & 1) === 1;
}

function getSelectedRange(startPosition: number, endPosition: number, scale: TimelineScale): TimeRange {
    return {
        start: scale.invert(Math.min(startPosition, endPosition)),
        end: scale.invert(Math.max(startPosition, endPosition)),
    };
}

function SelectionOverlay({ selection, scale }: { selection: RangeSelection; scale: TimelineScale }) {
    const left = Math.min(selection.startPosition, selection.currentPosition);
    const width = Math.abs(selection.currentPosition - selection.startPosition);

    return (
        <div className="timeline-plot timeline-selection-layer" aria-hidden>
            <div className="timeline-selection" style={{ left: `${left}%`, width: `${width}%` }}>
                {width > 0 && (
                    <span className="timeline-selection-label">
                        {formatTimelineRange(
                            getSelectedRange(selection.startPosition, selection.currentPosition, scale)
                        )}
                    </span>
                )}
            </div>
        </div>
    );
}

function getOverlapLabel(overlap: TimelineOverlap) {
    return `Overlap, ${formatTimelineRange(overlap)}: ${overlap.names.join(", ")}`;
}

function OverlapDetails({ overlap, isClickable }: { overlap: TimelineOverlap; isClickable: boolean }) {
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
            {isClickable && <div className="text-muted mt-1">Click to zoom in</div>}
        </div>
    );
}

function TimelineLegend({ items, hint }: { items: TimelineLegendItem[]; hint: string | null }) {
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
            {hint && <li className="timeline-legend-hint">{hint}</li>}
        </ul>
    );
}

function LegendSwatch({ item }: { item: TimelineLegendItem }) {
    return (
        <span
            className={classNames("timeline-legend-swatch", {
                [`timeline-cell-${item.color}`]: item.color,
                "timeline-cell-hatched": item.isHatched,
                "timeline-cell-grouped": item.isGrouped,
            })}
        />
    );
}
