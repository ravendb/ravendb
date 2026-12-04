import moment from "moment";
import { alignToStep, formatTimelineRange, getTimelineStep } from "./timelineUtils";

const HOUR_IN_MS = 3_600_000;
const DAY_IN_MS = 24 * HOUR_IN_MS;

function lastDays(days: number) {
    const end = moment("2026-11-25T10:37:12");
    return { start: end.clone().subtract(days, "days").toDate(), end: end.toDate() };
}

describe("getTimelineStep", () => {
    it.each([
        { days: 7, width: 940, step: 3 * HOUR_IN_MS },
        { days: 7, width: 1580, step: HOUR_IN_MS },
        { days: 30, width: 940, step: 12 * HOUR_IN_MS },
        { days: 365, width: 1580, step: 7 * DAY_IN_MS },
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

describe("alignToStep", () => {
    it("moves the date back to a whole step of the local day", () => {
        const aligned = alignToStep(lastDays(7).start, 3 * HOUR_IN_MS);

        expect(moment(aligned).format("YYYY-MM-DD HH:mm:ss")).toBe("2026-11-18 09:00:00");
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
