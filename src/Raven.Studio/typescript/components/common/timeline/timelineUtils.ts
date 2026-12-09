import { scaleTime } from "d3-scale";
import moment from "moment";
import { MS_IN } from "common/constants/time";

export interface TimeRange {
    start: Date;
    end: Date;
}

export interface TimelineTick {
    date: Date;
    label: string;
    position: number;
}

export const TIMELINE_LABEL_WIDTH_IN_PX = 200;

const MIN_CELL_WIDTH_IN_PX = 8;

export const TIMELINE_STEPS_IN_MS = [
    MS_IN.second,
    5 * MS_IN.second,
    10 * MS_IN.second,
    15 * MS_IN.second,
    30 * MS_IN.second,
    MS_IN.minute,
    5 * MS_IN.minute,
    15 * MS_IN.minute,
    30 * MS_IN.minute,
    MS_IN.hour,
    3 * MS_IN.hour,
    6 * MS_IN.hour,
    12 * MS_IN.hour,
    MS_IN.day,
    2 * MS_IN.day,
    7 * MS_IN.day,
    30 * MS_IN.day,
];

export const MIN_TIMELINE_STEP_IN_MS = TIMELINE_STEPS_IN_MS[0];

export function getTimelineStep({ start, end }: TimeRange, timelineWidthInPx: number): number {
    const laneWidthInPx = Math.max(timelineWidthInPx - TIMELINE_LABEL_WIDTH_IN_PX, MIN_CELL_WIDTH_IN_PX);
    const maxCellsCount = laneWidthInPx / MIN_CELL_WIDTH_IN_PX;
    const durationInMs = end.getTime() - start.getTime();

    return TIMELINE_STEPS_IN_MS.find((step) => durationInMs / step <= maxCellsCount) ?? TIMELINE_STEPS_IN_MS.at(-1);
}

export function getGridStart(range: TimeRange, stepInMs: number): Date {
    return alignToStep(range.start, stepInMs, moment(range.start).startOf("day").toDate());
}

export function snapRangeToStep({ start, end }: TimeRange, stepInMs: number, gridStart: Date): TimeRange {
    const alignedEnd = alignToStep(end, stepInMs, gridStart);

    return {
        start: alignToStep(start, stepInMs, gridStart),
        end: alignedEnd < end ? new Date(alignedEnd.getTime() + stepInMs) : alignedEnd,
    };
}

export function intersectRanges(range: TimeRange, bounds: TimeRange): TimeRange {
    return {
        start: range.start < bounds.start ? bounds.start : range.start,
        end: range.end > bounds.end ? bounds.end : range.end,
    };
}

export function moveRangeInto(range: TimeRange, bounds: TimeRange): TimeRange {
    const durationInMs = Math.min(getDurationInMs(range), getDurationInMs(bounds));

    if (range.start < bounds.start) {
        return { start: bounds.start, end: new Date(bounds.start.getTime() + durationInMs) };
    }
    if (range.end > bounds.end) {
        return { start: new Date(bounds.end.getTime() - durationInMs), end: bounds.end };
    }
    return range;
}

export function shiftRange(range: TimeRange, stepsCount: number): TimeRange {
    return shiftRangeBy(range, stepsCount * getDurationInMs(range));
}

export function getDurationInMs({ start, end }: TimeRange) {
    return end.getTime() - start.getTime();
}

export function getLaterHalf(range: TimeRange): TimeRange {
    return { start: new Date(range.start.getTime() + getDurationInMs(range) / 2), end: range.end };
}

export function moveRangeToStart(range: TimeRange, bounds: TimeRange): TimeRange {
    return moveRangeInto(shiftRangeBy(range, bounds.start.getTime() - range.start.getTime()), bounds);
}

export function moveRangeToEnd(range: TimeRange, bounds: TimeRange): TimeRange {
    return moveRangeInto(shiftRangeBy(range, bounds.end.getTime() - range.end.getTime()), bounds);
}

export function createTimelineScale({ start, end }: TimeRange) {
    return scaleTime().domain([start, end]).range([0, 100]).clamp(true);
}

const TICKS_COUNT = 8;

export function getTimelineTicks(range: TimeRange): TimelineTick[] {
    const scale = createTimelineScale(range);

    return scale.ticks(TICKS_COUNT).map((date) => {
        const value = moment(date);

        return {
            date,
            label: value.isSame(value.clone().startOf("day"))
                ? value.format("MMM D")
                : value.format(getTimeFormat(value)),
            position: scale(date),
        };
    });
}

export function getTimelineKey(...ids: string[]) {
    return ids.map(encodeURIComponent).join("/");
}

export function isInRange(item: TimeRange, range: TimeRange) {
    return item.end >= range.start && item.start <= range.end;
}

export function formatTimelineDate(date: Date | string) {
    return moment(date).format("MMM D, HH:mm:ss");
}

export function formatTimelineRange({ start, end }: TimeRange) {
    const startValue = moment(start);
    const endValue = moment(end);
    const timeFormat = startValue.seconds() || endValue.seconds() ? "HH:mm:ss" : "HH:mm";
    const endFormat = startValue.isSame(endValue, "day") ? timeFormat : `MMM D, ${timeFormat}`;

    return `${startValue.format(`MMM D, ${timeFormat}`)} - ${endValue.format(endFormat)}`;
}

function alignToStep(date: Date, stepInMs: number, gridStart: Date): Date {
    const gridStartInMs = gridStart.getTime();

    return new Date(gridStartInMs + Math.floor((date.getTime() - gridStartInMs) / stepInMs) * stepInMs);
}

export function shiftRangeBy(range: TimeRange, offsetInMs: number): TimeRange {
    return { start: new Date(range.start.getTime() + offsetInMs), end: new Date(range.end.getTime() + offsetInMs) };
}

function getTimeFormat(value: moment.Moment) {
    return value.seconds() ? "HH:mm:ss" : "HH:mm";
}
