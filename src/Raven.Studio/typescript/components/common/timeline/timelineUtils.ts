import { scaleTime } from "d3-scale";
import moment from "moment";

export interface TimeRange {
    start: Date;
    end: Date;
}

export interface TimelineOverlap<T extends TimeRange> extends TimeRange {
    items: T[];
}

export interface TimelineTick {
    date: Date;
    label: string;
    position: number;
}

const MIN_DURATION_IN_MS = 1;

export function findOverlaps<T extends TimeRange>(items: T[]): TimelineOverlap<T>[] {
    const events = items
        .flatMap((item) => {
            const start = item.start.getTime();
            const end = Math.max(item.end.getTime(), start + MIN_DURATION_IN_MS);
            return [
                { time: start, item, isStart: true },
                { time: end, item, isStart: false },
            ];
        })
        .sort((a, b) => a.time - b.time || Number(a.isStart) - Number(b.isStart));

    const activeItems = new Set<T>();
    const overlaps: TimelineOverlap<T>[] = [];
    let current: { start: number; items: Set<T> } = null;

    for (const event of events) {
        if (event.isStart) {
            activeItems.add(event.item);
        } else {
            activeItems.delete(event.item);
        }

        if (activeItems.size >= 2) {
            current ??= { start: event.time, items: new Set() };
            activeItems.forEach((item) => current.items.add(item));
        } else if (current) {
            overlaps.push({ start: new Date(current.start), end: new Date(event.time), items: [...current.items] });
            current = null;
        }
    }

    return overlaps;
}

export function createTimelineScale({ start, end }: TimeRange) {
    return scaleTime().domain([start, end]).range([0, 100]).clamp(true);
}

const TICKS_COUNT = 8;

export function getTimelineTicks(range: TimeRange): TimelineTick[] {
    const scale = createTimelineScale(range);

    return scale.ticks(TICKS_COUNT).map((date) => {
        const value = moment(date);
        const isDayStart = value.isSame(value.clone().startOf("day"));

        return {
            date,
            label: isDayStart ? value.format("MMM D") : value.format("HH:mm"),
            position: scale(date),
        };
    });
}

export function isInRange(item: TimeRange, range: TimeRange) {
    return item.end >= range.start && item.start <= range.end;
}

export function formatTimelineDate(date: Date) {
    return moment(date).format("MMM D, HH:mm:ss");
}
