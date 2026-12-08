import "./Timeline.scss";
import {
    CSSProperties,
    FocusEvent,
    KeyboardEvent,
    memo,
    MouseEvent,
    PointerEvent,
    ReactNode,
    useCallback,
    useMemo,
    useRef,
    useState,
} from "react";
import classNames from "classnames";
import { sumBy } from "lodash";
import Button from "react-bootstrap/Button";
import Overlay from "react-bootstrap/Overlay";
import Tooltip from "react-bootstrap/Tooltip";
import genUtils from "common/generalUtils";
import ColumnResize from "components/common/ColumnResize";
import { Icon } from "components/common/Icon";
import useResizableWidth from "components/hooks/useResizableWidth";
import { useResizeObserver } from "components/hooks/useResizeObserver";
import IconName from "typings/server/icons";
import { ThemeColor } from "components/models/common";
import {
    createTimelineScale,
    formatTimelineRange,
    getTimelineTicks,
    isInRange,
    TIMELINE_LABEL_WIDTH_IN_PX,
    TimelineTick,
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
    hint?: string;
    isMuted?: boolean;
    cells: T[];
}

export interface TimelineSection<T extends TimelineCell = TimelineCell> {
    id: string;
    title?: string;
    rows: TimelineRow<T>[];
}

export interface TimelineSubgroup<T extends TimelineCell = TimelineCell> {
    id: string;
    title: string;
    note?: string;
    overlaps: TimelineOverlap[];
    sections: TimelineSection<T>[];
}

export interface TimelineGroup<T extends TimelineCell = TimelineCell> {
    id: string;
    title: string;
    icon?: IconName;
    iconColor?: ThemeColor;
    overlaps: TimelineOverlap[];
    sections: TimelineSection<T>[];
    subgroups: TimelineSubgroup<T>[];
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

const MAX_ROWS_EXPANDED_BY_DEFAULT = 30;

const MIN_LABEL_WIDTH_IN_PX = 120;

const MAX_LABEL_WIDTH_RATIO = 0.5;

const MIN_TICK_LABEL_DISTANCE_FROM_RESIZER_IN_PX = 40;

const TRACK_SELECTOR = "[data-timeline-track]";

const ITEM_SELECTOR = "[data-timeline-item]";

const LABEL_RESIZER_CLASS_NAME = "timeline-label-resizer";

type TimelineStyle = CSSProperties & Record<"--timeline-label-width", string>;

type TimelineScale = ReturnType<typeof createTimelineScale>;

type TrackItems<T extends TimelineCell> = { cells: T[] } | { overlaps: TimelineOverlap[] };

type TrackItem<T extends TimelineCell> = { cell: T } | { overlap: TimelineOverlap };

interface CollapseState {
    isCollapsedByDefault: boolean;
    toggledKeys: ReadonlySet<string>;
}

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
    const timelineRef = useRef<HTMLDivElement>(null);
    const plotRef = useRef<HTMLDivElement>(null);
    const pendingSelection = useRef<SelectionStart>(null);
    const [selection, setSelection] = useState<RangeSelection>(null);
    const isClickAfterSelection = useRef(false);
    const [collapse, setCollapse] = useState<CollapseState>(() => ({
        isCollapsedByDefault: getCollapsibleRowsCount(groups) > MAX_ROWS_EXPANDED_BY_DEFAULT,
        toggledKeys: new Set(),
    }));

    const { width: timelineWidth } = useResizeObserver({ ref: timelineRef });
    const maxLabelWidth = Math.max(
        timelineWidth ? Math.round(timelineWidth * MAX_LABEL_WIDTH_RATIO) : TIMELINE_LABEL_WIDTH_IN_PX,
        MIN_LABEL_WIDTH_IN_PX
    );
    const labelResize = useResizableWidth({
        initialWidth: TIMELINE_LABEL_WIDTH_IN_PX,
        minWidth: MIN_LABEL_WIDTH_IN_PX,
        maxWidth: maxLabelWidth,
        placement: "right",
    });
    const labelWidth = Math.round(Math.min(labelResize.width, maxLabelWidth));
    const timelineStyle: TimelineStyle = { "--timeline-label-width": `${labelWidth}px` };

    const axisRef = useRef<HTMLDivElement>(null);
    const { width: axisWidth } = useResizeObserver({ ref: axisRef });

    const scale = useMemo(() => createTimelineScale(range), [range]);
    const ticks = useMemo(() => getTimelineTicks(range), [range]);
    const tracksByKey = useMemo(() => getTracksByKey(groups), [groups]);
    const subgroupKeys = useMemo(() => getSubgroupKeys(groups), [groups]);
    const areAllSubgroupsExpanded = subgroupKeys.every((subgroupKey) => !isCollapsed(collapse, subgroupKey));

    const toggleSubgroup = useCallback(
        (subgroupKey: string) =>
            setCollapse((current) => ({ ...current, toggledKeys: toggleKey(current.toggledKeys, subgroupKey) })),
        []
    );

    const toggleAllSubgroups = () =>
        setCollapse({ isCollapsedByDefault: areAllSubgroupsExpanded, toggledKeys: new Set() });

    const visibleTooltip = activeTooltip?.groups === groups ? activeTooltip : null;

    const findItem = (target: EventTarget) => {
        if (!(target instanceof Element)) {
            return null;
        }

        const element = target.closest<HTMLElement>(ITEM_SELECTOR);
        const track = tracksByKey.get(element?.closest<HTMLElement>(TRACK_SELECTOR)?.dataset.timelineTrack);
        const item = track ? findTrackItem(track, element.dataset.timelineItem) : null;

        return item ? { element, item } : null;
    };

    // Each target gets a new Overlay: moving an open Popper to another target clears its position
    // for a frame, so the tooltip drops to the end of the page and makes it scroll.
    const showItemTooltip = (e: MouseEvent | FocusEvent) => {
        const found = selection ? null : findItem(e.target);
        if (!found) {
            setActiveTooltip(null);
            return;
        }
        if (visibleTooltip?.target === found.element) {
            return;
        }

        const content =
            "cell" in found.item ? (
                renderCellDetails(found.item.cell)
            ) : (
                <OverlapDetails overlap={found.item.overlap} isClickable={onRangeSelect != null} />
            );
        shownTooltipsCount.current += 1;
        setActiveTooltip({ overlayKey: shownTooltipsCount.current, target: found.element, content, groups });
    };

    const clickItem = (e: MouseEvent) => {
        const item = findItem(e.target)?.item;
        if (!item) {
            return;
        }

        if ("cell" in item) {
            onCellClick?.(item.cell);
        } else {
            onRangeSelect?.({ start: item.overlap.start, end: item.overlap.end });
        }
    };

    const getPlotPosition = (clientX: number) => {
        const { left, width } = plotRef.current.getBoundingClientRect();
        return width > 0 ? Math.min(Math.max(((clientX - left) / width) * 100, 0), 100) : 0;
    };

    // Without a captured pointer, the body gets no pointer up when the button is released outside of it.
    const forgetPendingSelection = () => {
        pendingSelection.current = null;
    };

    const startSelection = (e: PointerEvent<HTMLDivElement>) => {
        isClickAfterSelection.current = false;
        forgetPendingSelection();
        if (!onRangeSelect || e.button !== 0 || e.pointerType === "touch" || isOnLabelResizer(e.target)) {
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

    const cancelSelection = () => {
        forgetPendingSelection();
        setSelection(null);
    };

    const endSelection = (e: PointerEvent<HTMLDivElement>) => {
        forgetPendingSelection();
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
        <div
            ref={timelineRef}
            className={classNames("timeline", { "timeline-resizing-labels": labelResize.isDragging })}
            style={timelineStyle}
        >
            <div
                className={classNames("timeline-body", {
                    "timeline-body-selectable": onRangeSelect,
                    "timeline-body-selecting": selection,
                })}
                onPointerDown={startSelection}
                onPointerMove={moveSelection}
                onPointerUp={endSelection}
                onPointerCancel={cancelSelection}
                onPointerLeave={forgetPendingSelection}
                onClickCapture={ignoreClickAfterSelection}
            >
                <div className="timeline-row timeline-axis-row">
                    <div className="timeline-axis-label">
                        {subgroupKeys.length > 0 && (
                            <Button
                                variant="link"
                                size="xs"
                                className="timeline-toggle-all"
                                onClick={toggleAllSubgroups}
                            >
                                <Icon icon={areAllSubgroupsExpanded ? "collapse-vertical" : "expand-vertical"} />
                                {areAllSubgroupsExpanded ? "Collapse all" : "Expand all"}
                            </Button>
                        )}
                        <ColumnResize
                            className={LABEL_RESIZER_CLASS_NAME}
                            placement="right"
                            title="Drag to resize the names, double-click to reset"
                            aria-label="Width of the names"
                            aria-valuenow={labelWidth}
                            aria-valuemin={MIN_LABEL_WIDTH_IN_PX}
                            aria-valuemax={maxLabelWidth}
                            handleMouseDown={labelResize.handleMouseDown}
                            onKeyDown={labelResize.handleKeyDown}
                            onDoubleClick={labelResize.resetWidth}
                        >
                            <Icon icon="resize-horizontal" margin="m-0" />
                        </ColumnResize>
                    </div>
                    <div ref={axisRef} className="timeline-axis">
                        {selection && (
                            <div className="timeline-selection" style={getSelectionStyle(selection)} aria-hidden />
                        )}
                        {ticks
                            .filter((tick) => !isTickLabelAtResizer(tick, axisWidth))
                            .map((tick) => (
                                <span
                                    key={tick.date.getTime()}
                                    className="timeline-tick"
                                    style={{ left: `${tick.position}%` }}
                                >
                                    {tick.label}
                                </span>
                            ))}
                    </div>
                </div>
                <div
                    className="timeline-content"
                    onClick={clickItem}
                    onMouseOver={showItemTooltip}
                    onMouseLeave={() => setActiveTooltip(null)}
                    onFocus={showItemTooltip}
                    onBlur={() => setActiveTooltip(null)}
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
                            collapse={collapse}
                            isCellClickable={onCellClick != null}
                            isOverlapClickable={onRangeSelect != null}
                            onToggleSubgroup={toggleSubgroup}
                        />
                    ))}
                    {selection && <SelectionOverlay selection={selection} scale={scale} />}
                </div>
            </div>
            <TimelineLegend items={legend} hint={onRangeSelect ? "Drag to zoom in" : null} />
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

interface TimelineRowsProps {
    range: TimeRange;
    scale: TimelineScale;
    isCellClickable: boolean;
    isOverlapClickable: boolean;
}

interface TimelineGroupRowsProps extends TimelineRowsProps {
    group: TimelineGroup;
    collapse: CollapseState;
    onToggleSubgroup: (subgroupKey: string) => void;
}

const TimelineGroupRows = memo(function TimelineGroupRows({
    group,
    collapse,
    onToggleSubgroup,
    ...rowsProps
}: TimelineGroupRowsProps) {
    const groupKey = getKey(group.id);

    return (
        <div role="group" aria-label={group.title} className="timeline-group">
            <div className="timeline-group-header">
                <div className="timeline-row timeline-group-row">
                    <div className="timeline-label" title={group.title}>
                        {group.icon && <Icon icon={group.icon} color={group.iconColor} />}
                        {group.title}
                    </div>
                    <div className="timeline-lane">
                        <TimelineTrack
                            trackKey={getOverlapsTrackKey(groupKey)}
                            label={`${group.title} overlaps`}
                            overlaps={group.overlaps}
                            range={rowsProps.range}
                            scale={rowsProps.scale}
                            isClickable={rowsProps.isOverlapClickable}
                        />
                    </div>
                </div>
            </div>
            {group.sections.length > 0 && (
                <div className="timeline-rows">
                    <TimelineSections parentKey={groupKey} sections={group.sections} {...rowsProps} />
                </div>
            )}
            {group.subgroups.map((subgroup) => {
                const subgroupKey = getKey(group.id, subgroup.id);

                return (
                    <TimelineSubgroupRows
                        key={subgroup.id}
                        subgroupKey={subgroupKey}
                        subgroup={subgroup}
                        isCollapsed={isCollapsed(collapse, subgroupKey)}
                        onToggle={onToggleSubgroup}
                        {...rowsProps}
                    />
                );
            })}
        </div>
    );
});

interface TimelineSubgroupRowsProps extends TimelineRowsProps {
    subgroupKey: string;
    subgroup: TimelineSubgroup;
    isCollapsed: boolean;
    onToggle: (subgroupKey: string) => void;
}

const TimelineSubgroupRows = memo(function TimelineSubgroupRows({
    subgroupKey,
    subgroup,
    isCollapsed,
    onToggle,
    ...rowsProps
}: TimelineSubgroupRowsProps) {
    const fullTitle = [subgroup.title, subgroup.note].filter(Boolean).join(", ");

    return (
        <div
            role="group"
            aria-label={fullTitle}
            className={classNames("timeline-subgroup", { "timeline-subgroup-expanded": !isCollapsed })}
        >
            <div className="timeline-row timeline-subgroup-row">
                <button
                    type="button"
                    className="timeline-label timeline-subgroup-toggle"
                    title={fullTitle}
                    aria-expanded={!isCollapsed}
                    onClick={() => onToggle(subgroupKey)}
                >
                    <Icon icon={isCollapsed ? "chevron-right" : "chevron-down"} margin="m-0" />
                    <span className="timeline-label-text">{subgroup.title}</span>
                    {subgroup.note && <span className="timeline-label-note">{subgroup.note}</span>}
                </button>
                <div className="timeline-lane">
                    <TimelineTrack
                        trackKey={getOverlapsTrackKey(subgroupKey)}
                        label={`${fullTitle} overlaps`}
                        overlaps={subgroup.overlaps}
                        range={rowsProps.range}
                        scale={rowsProps.scale}
                        isClickable={rowsProps.isOverlapClickable}
                    />
                </div>
            </div>
            {!isCollapsed && (
                <div className="timeline-rows">
                    <TimelineSections parentKey={subgroupKey} sections={subgroup.sections} {...rowsProps} />
                </div>
            )}
        </div>
    );
});

interface TimelineSectionsProps extends TimelineRowsProps {
    parentKey: string;
    sections: TimelineSection[];
}

function TimelineSections({ parentKey, sections, range, scale, isCellClickable }: TimelineSectionsProps) {
    return sections.map((section) => {
        const rows = section.rows.map((row) => (
            <div key={row.id} className="timeline-row timeline-task-row">
                <div
                    className={classNames("timeline-label", { "timeline-label-muted": row.isMuted })}
                    title={row.hint ?? row.title}
                >
                    {row.title}
                </div>
                <div className="timeline-lane">
                    <TimelineTrack
                        trackKey={getRowTrackKey(parentKey, section.id, row.id)}
                        label={row.title}
                        cells={row.cells}
                        range={range}
                        scale={scale}
                        isClickable={isCellClickable}
                    />
                </div>
            </div>
        ));

        if (!section.title) {
            return rows;
        }

        return (
            <div key={section.id} role="group" aria-label={section.title} className="timeline-section">
                <div className="timeline-section-title">{section.title}</div>
                {rows}
            </div>
        );
    });
}

interface TimelineTrackButton extends TimeRange {
    id: string;
    className: string;
    label: string;
}

interface TimelineTrackBaseProps {
    trackKey: string;
    label: string;
    range: TimeRange;
    scale: TimelineScale;
    isClickable: boolean;
}

type TimelineTrackProps = TimelineTrackBaseProps &
    ({ cells: TimelineCell[]; overlaps?: never } | { overlaps: TimelineOverlap[]; cells?: never });

const TimelineTrack = memo(function TimelineTrack({
    trackKey,
    label,
    cells,
    overlaps,
    range,
    scale,
    isClickable,
}: TimelineTrackProps) {
    const [focusedIndex, setFocusedIndex] = useState(0);
    const buttons = cells
        ? cells.filter((cell) => isInRange(cell, range)).map(getCellButton)
        : overlaps.filter((overlap) => isInRange(overlap, range)).map(getOverlapButton);
    const tabbableIndex = Math.min(focusedIndex, buttons.length - 1);

    const moveFocus = (e: KeyboardEvent<HTMLDivElement>) => {
        const nextIndex = getNextFocusedIndex(e.key, tabbableIndex, buttons.length);
        if (nextIndex == null) {
            return;
        }

        e.preventDefault();
        e.currentTarget.querySelectorAll("button")[nextIndex]?.focus();
    };

    if (buttons.length === 0) {
        return <div className="timeline-lane-track" />;
    }

    return (
        <div
            className="timeline-lane-track"
            role="toolbar"
            aria-label={label}
            data-timeline-track={trackKey}
            onKeyDown={moveFocus}
        >
            {buttons.map((button, index) => (
                <button
                    key={button.id}
                    type="button"
                    className={classNames(button.className, { "timeline-cell-clickable": isClickable })}
                    style={getCellStyle(button, scale)}
                    aria-label={button.label}
                    data-timeline-item={button.id}
                    tabIndex={index === tabbableIndex ? 0 : -1}
                    onFocus={() => setFocusedIndex(index)}
                />
            ))}
        </div>
    );
});

function getCellButton({ id, start, end, color, isHatched, isGrouped, label }: TimelineCell): TimelineTrackButton {
    const className = classNames("timeline-cell", `timeline-cell-${color}`, {
        "timeline-cell-hatched": isHatched,
        "timeline-cell-grouped": isGrouped,
    });

    return { id, start, end, className, label };
}

function getOverlapButton(overlap: TimelineOverlap): TimelineTrackButton {
    return {
        id: overlap.id,
        start: overlap.start,
        end: overlap.end,
        className: "timeline-cell timeline-overlap",
        label: `Overlap, ${formatTimelineRange(overlap)}: ${overlap.names.join(", ")}`,
    };
}

function getTracksByKey<T extends TimelineCell>(groups: TimelineGroup<T>[]) {
    const tracksByKey = new Map<string, TrackItems<T>>();

    const addRows = (parentKey: string, sections: TimelineSection<T>[]) => {
        for (const section of sections) {
            for (const row of section.rows) {
                tracksByKey.set(getRowTrackKey(parentKey, section.id, row.id), { cells: row.cells });
            }
        }
    };

    for (const group of groups) {
        const groupKey = getKey(group.id);
        tracksByKey.set(getOverlapsTrackKey(groupKey), { overlaps: group.overlaps });
        addRows(groupKey, group.sections);

        for (const subgroup of group.subgroups) {
            const subgroupKey = getKey(group.id, subgroup.id);
            tracksByKey.set(getOverlapsTrackKey(subgroupKey), { overlaps: subgroup.overlaps });
            addRows(subgroupKey, subgroup.sections);
        }
    }

    return tracksByKey;
}

function findTrackItem<T extends TimelineCell>(track: TrackItems<T>, id: string): TrackItem<T> | null {
    if ("cells" in track) {
        const cell = track.cells.find((x) => x.id === id);
        return cell ? { cell } : null;
    }

    const overlap = track.overlaps.find((x) => x.id === id);
    return overlap ? { overlap } : null;
}

function getKey(...ids: string[]) {
    return ids.map(encodeURIComponent).join("/");
}

function getRowTrackKey(parentKey: string, sectionId: string, rowId: string) {
    return `${parentKey}/${getKey(sectionId, rowId)}`;
}

function getOverlapsTrackKey(parentKey: string) {
    return `${parentKey}#overlaps`;
}

function getSubgroupKeys(groups: TimelineGroup[]) {
    return groups.flatMap((group) => group.subgroups.map((subgroup) => getKey(group.id, subgroup.id)));
}

function getCollapsibleRowsCount(groups: TimelineGroup[]) {
    return sumBy(groups, (group) =>
        sumBy(group.subgroups, (subgroup) => sumBy(subgroup.sections, (section) => section.rows.length))
    );
}

function isCollapsed({ isCollapsedByDefault, toggledKeys }: CollapseState, subgroupKey: string) {
    return isCollapsedByDefault !== toggledKeys.has(subgroupKey);
}

function toggleKey(keys: ReadonlySet<string>, key: string): ReadonlySet<string> {
    const toggledKeys = new Set(keys);
    if (!toggledKeys.delete(key)) {
        toggledKeys.add(key);
    }
    return toggledKeys;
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

function isOnLabelResizer(target: EventTarget) {
    return target instanceof Element && target.closest(`.${LABEL_RESIZER_CLASS_NAME}`) != null;
}

function isTickLabelAtResizer(tick: TimelineTick, axisWidth: number | undefined) {
    return axisWidth != null && (tick.position / 100) * axisWidth < MIN_TICK_LABEL_DISTANCE_FROM_RESIZER_IN_PX;
}

function getSelectionStyle({ startPosition, currentPosition }: RangeSelection): CSSProperties {
    return {
        left: `${Math.min(startPosition, currentPosition)}%`,
        width: `${Math.abs(currentPosition - startPosition)}%`,
    };
}

function SelectionOverlay({ selection, scale }: { selection: RangeSelection; scale: TimelineScale }) {
    return (
        <div className="timeline-plot timeline-selection-layer" aria-hidden>
            <div className="timeline-selection" style={getSelectionStyle(selection)}>
                {selection.currentPosition !== selection.startPosition && (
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
