import { useResettableState } from "components/hooks/useResettableState";
import {
    getDurationInMs,
    intersectRanges,
    moveRangeInto,
    moveRangeToEnd,
    moveRangeToStart,
    shiftRange,
    TimeRange,
} from "./timelineUtils";

export type TimelineZoom = ReturnType<typeof useTimelineZoom>;

export function useTimelineZoom(fullRange: TimeRange, resetKey: unknown) {
    const [ranges, setRanges] = useResettableState<TimeRange[]>([], [resetKey]);

    const range = ranges.at(-1) ?? fullRange;
    const isZoomed = ranges.length > 0;

    const zoomIn = (target: TimeRange) => setRanges([...ranges, intersectRanges(target, fullRange)]);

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

function getWindowAround(parent: TimeRange, current: TimeRange): TimeRange {
    const parentDurationInMs = getDurationInMs(parent);
    const currentCenter = current.start.getTime() + getDurationInMs(current) / 2;
    const windowsCount = Math.floor((currentCenter - parent.start.getTime()) / parentDurationInMs);

    return shiftRange(parent, windowsCount);
}
