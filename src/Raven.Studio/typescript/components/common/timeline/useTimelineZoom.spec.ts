import { act, renderHook } from "@testing-library/react";
import { MS_IN } from "common/constants/time";
import { TimeRange } from "./timelineUtils";
import { useTimelineZoom } from "./useTimelineZoom";

const DAY_START = new Date("2026-12-01T00:00:00.000Z").getTime();

function hoursRange(startHour: number, endHour: number): TimeRange {
    return {
        start: new Date(DAY_START + startHour * MS_IN.hour),
        end: new Date(DAY_START + endHour * MS_IN.hour),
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

    it("keeps every zoom level at the end of the range at the end, so zooming out still shows the newest data", () => {
        const { result, rerender } = renderZoom(hoursRange(0, 48));

        act(() => result.current.zoomIn(hoursRange(24, 48)));
        act(() => result.current.zoomIn(hoursRange(47, 48)));
        rerender({ fullRange: hoursRange(1, 49) });
        act(() => result.current.zoomOut());

        expect(result.current.range).toEqual(hoursRange(25, 49));

        rerender({ fullRange: hoursRange(2, 50) });

        expect(result.current.range).toEqual(hoursRange(26, 50));
    });

    it("drops only the zoom levels that the range has moved past", () => {
        const { result, rerender } = renderZoom(hoursRange(0, 24));

        act(() => result.current.zoomIn(hoursRange(0, 12)));
        act(() => result.current.zoomIn(hoursRange(0, 2)));
        rerender({ fullRange: hoursRange(3, 27) });

        expect(result.current.range).toEqual(hoursRange(3, 12));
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
