import moment from "moment";
import { TimeInMs } from "common/constants/timeInMs";
import { formatTimelineRange, getGridStart, getTimelineStep, snapRangeToStep } from "./timelineUtils";

function lastDays(days: number) {
    const end = moment("2026-11-25T10:37:12");
    return { start: end.clone().subtract(days, "days").toDate(), end: end.toDate() };
}

describe("getTimelineStep", () => {
    it.each([
        { days: 7, width: 940, step: 3 * TimeInMs.Hour },
        { days: 7, width: 1580, step: TimeInMs.Hour },
        { days: 30, width: 940, step: 12 * TimeInMs.Hour },
        { days: 365, width: 1580, step: 7 * TimeInMs.Day },
    ])("keeps the cells of $days days readable at $width px", ({ days, width, step }) => {
        expect(getTimelineStep(lastDays(days), width)).toBe(step);
    });

    it("goes down to one second for a short range", () => {
        const start = moment("2026-11-25T10:00:00");

        expect(getTimelineStep({ start: start.toDate(), end: start.clone().add(1, "minute").toDate() }, 1580)).toBe(
            1000
        );
    });
});

describe("getGridStart", () => {
    it("moves the start back to a whole step of the local day", () => {
        const gridStart = getGridStart(lastDays(7), 3 * TimeInMs.Hour);

        expect(moment(gridStart).format("YYYY-MM-DD HH:mm:ss")).toBe("2026-11-18 09:00:00");
    });
});

describe("snapRangeToStep", () => {
    it("snaps to the grid of steps longer than one day", () => {
        const stepInMs = 7 * TimeInMs.Day;
        const gridStart = getGridStart(lastDays(365), stepInMs);
        const selected = {
            start: moment(gridStart).add(10, "days").toDate(),
            end: moment(gridStart).add(16, "days").toDate(),
        };

        const snapped = snapRangeToStep(selected, stepInMs, gridStart);

        expect(snapped.start.getTime() - gridStart.getTime()).toBe(stepInMs);
        expect(snapped.end.getTime() - gridStart.getTime()).toBe(3 * stepInMs);
    });
});

describe("formatTimelineRange", () => {
    it("shows the day once for a range within one day", () => {
        const start = moment("2026-11-24T12:00:00");

        expect(formatTimelineRange({ start: start.toDate(), end: start.clone().add(3, "hours").toDate() })).toBe(
            "Nov 24, 12:00 - 15:00"
        );
    });

    it("shows both days and the seconds when they are needed", () => {
        const start = moment("2026-11-24T23:59:30");

        expect(formatTimelineRange({ start: start.toDate(), end: start.clone().add(1, "minute").toDate() })).toBe(
            "Nov 24, 23:59:30 - Nov 25, 00:00:30"
        );
    });
});
