import { useState } from "react";
import { getDurationInMs, intersectRanges, moveRangeInto, shiftRange, TimeRange } from "./timelineUtils";

interface ZoomState<T> {
    resetKey: T;
    ranges: TimeRange[];
}

export type TimelineZoom = ReturnType<typeof useTimelineZoom>;

export function useTimelineZoom<T>(fullRange: TimeRange, resetKey: T) {
    const [state, setState] = useState<ZoomState<T>>({ resetKey, ranges: [] });

    const ranges = state.resetKey === resetKey ? state.ranges : [];
    const range = ranges.at(-1) ?? fullRange;
    const isZoomed = ranges.length > 0;

    const setRanges = (newRanges: TimeRange[]) => setState({ resetKey, ranges: newRanges });

    const zoomIn = (target: TimeRange) => setRanges([...ranges, intersectRanges(target, fullRange)]);

    const zoomOut = () => {
        const parent = ranges.at(-2) ?? fullRange;
        const parentWindow = moveRangeInto(getWindowAround(parent, range), fullRange);

        setRanges(ranges.length > 1 ? [...ranges.slice(0, -2), parentWindow] : []);
    };

    const pan = (stepsCount: number) =>
        setRanges([...ranges.slice(0, -1), moveRangeInto(shiftRange(range, stepsCount), fullRange)]);

    return {
        range,
        isZoomed,
        zoomIn,
        zoomOut,
        canPanBack: isZoomed && range.start > fullRange.start,
        canPanForward: isZoomed && range.end < fullRange.end,
        panBack: () => pan(-1),
        panForward: () => pan(1),
        reset: () => setRanges([]),
    };
}

function getWindowAround(parent: TimeRange, current: TimeRange): TimeRange {
    const parentDurationInMs = getDurationInMs(parent);
    const currentCenter = current.start.getTime() + getDurationInMs(current) / 2;
    const windowsCount = Math.floor((currentCenter - parent.start.getTime()) / parentDurationInMs);

    return shiftRange(parent, windowsCount);
}
