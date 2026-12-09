import { act, renderHook } from "@testing-library/react";
import { TimeInMs } from "common/constants/timeInMs";
import { TimeRange } from "./timelineUtils";
import { useTimelineZoom } from "./useTimelineZoom";

const DAY_START = new Date("2026-12-01T00:00:00.000Z").getTime();

function hoursRange(startHour: number, endHour: number): TimeRange {
    return {
        start: new Date(DAY_START + startHour * TimeInMs.Hour),
        end: new Date(DAY_START + endHour * TimeInMs.Hour),
    };
}

function renderZoom(fullRange: TimeRange) {
    return renderHook(({ fullRange }) => useTimelineZoom(fullRange, "key"), { initialProps: { fullRange } });
}

describe("useTimelineZoom", () => {
    it("keeps a zoom at the end of the range at the end when the range moves forward", () => {
        const { result, rerender } = renderZoom(hoursRange(0, 24));

        act(() => result.current.zoomIn(hoursRange(20, 24)));
        rerender({ fullRange: hoursRange(1, 25) });

        expect(result.current.range).toEqual(hoursRange(21, 25));
    });

    it("keeps a zoom in the middle of the range where it is when the range moves forward", () => {
        const { result, rerender } = renderZoom(hoursRange(0, 24));

        act(() => result.current.zoomIn(hoursRange(10, 14)));
        rerender({ fullRange: hoursRange(1, 25) });

        expect(result.current.range).toEqual(hoursRange(10, 14));
    });

    it("drops a zoom that the range has moved past", () => {
        const fullRange = hoursRange(0, 24);
        const { result, rerender } = renderZoom(fullRange);

        act(() => result.current.zoomIn(hoursRange(0, 2)));
        rerender({ fullRange: hoursRange(3, 27) });

        expect(result.current.isZoomed).toBe(false);
        expect(result.current.range).toEqual(hoursRange(3, 27));
    });

    it("ignores a zoom target outside of the range", () => {
        const fullRange = hoursRange(0, 24);
        const { result } = renderZoom(fullRange);

        act(() => result.current.zoomIn(hoursRange(30, 32)));

        expect(result.current.isZoomed).toBe(false);
        expect(result.current.range).toBe(fullRange);
    });
});
