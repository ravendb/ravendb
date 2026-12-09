import { useState } from "react";
import { useResettableState } from "components/hooks/useResettableState";
import {
    getDurationInMs,
    intersectRanges,
    moveRangeInto,
    moveRangeToEnd,
    moveRangeToStart,
    shiftRange,
    shiftRangeBy,
    TimeRange,
} from "./timelineUtils";

export type TimelineZoom = ReturnType<typeof useTimelineZoom>;

export function useTimelineZoom(fullRange: TimeRange, resetKey: unknown) {
    const [ranges, setRanges] = useResettableState<TimeRange[]>([], [resetKey]);
    const [previousFullRange, setPreviousFullRange] = useState(fullRange);

    if (previousFullRange !== fullRange) {
        setPreviousFullRange(fullRange);
        setRanges(followFullRange(ranges, previousFullRange, fullRange));
    }

    const range = ranges.at(-1) ?? fullRange;
    const isZoomed = ranges.length > 0;

    const zoomIn = (target: TimeRange) => {
        const zoomedRange = intersectRanges(target, fullRange);
        if (zoomedRange.start < zoomedRange.end) {
            setRanges([...ranges, zoomedRange]);
        }
    };

    const zoomOut = () => {
        const parent = ranges.at(-2) ?? fullRange;
        const parentWindow = moveRangeInto(getWindowAround(parent, range), fullRange);

        setRanges(ranges.length > 1 ? [...ranges.slice(0, -2), parentWindow] : []);
    };

    const moveTo = (target: TimeRange) => setRanges([...ranges.slice(0, -1), target]);

    const pan = (stepsCount: number) => moveTo(moveRangeInto(shiftRange(range, stepsCount), fullRange));

    return {
        range,
        isZoomed,
        zoomIn,
        zoomOut,
        canPanBack: isZoomed && range.start > fullRange.start,
        canPanForward: isZoomed && range.end < fullRange.end,
        panBack: () => pan(-1),
        panForward: () => pan(1),
        panToStart: () => moveTo(moveRangeToStart(range, fullRange)),
        panToEnd: () => moveTo(moveRangeToEnd(range, fullRange)),
        reset: () => setRanges([]),
    };
}

function followFullRange(ranges: TimeRange[], previousFullRange: TimeRange, fullRange: TimeRange): TimeRange[] {
    const current = ranges.at(-1);
    if (!current) {
        return ranges;
    }

    const endShiftInMs = fullRange.end.getTime() - previousFullRange.end.getTime();
    const isAtEnd = current.end.getTime() === previousFullRange.end.getTime();
    const followed = intersectRanges(isAtEnd ? shiftRangeBy(current, endShiftInMs) : current, fullRange);

    return followed.start < followed.end ? [...ranges.slice(0, -1), followed] : [];
}

function getWindowAround(parent: TimeRange, current: TimeRange): TimeRange {
    const parentDurationInMs = getDurationInMs(parent);
    const currentCenter = current.start.getTime() + getDurationInMs(current) / 2;
    const windowsCount = Math.floor((currentCenter - parent.start.getTime()) / parentDurationInMs);

    return shiftRange(parent, windowsCount);
}
