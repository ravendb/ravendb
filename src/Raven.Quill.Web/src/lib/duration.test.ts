import { describe, expect, it } from "vitest";
import {
    formatDuration,
    getListedValues,
    getVisibleUnits,
    hasSecondsPart,
    joinDuration,
    parseDuration,
    splitDuration,
} from "@/lib/duration";

const WITHOUT_SECONDS = getVisibleUnits(false);
const WITH_SECONDS = getVisibleUnits(true);

describe("formatDuration", () => {
    it("leaves out the zero units", () => {
        expect(formatDuration(30 * 24 * 60 * 60, WITHOUT_SECONDS)).toBe("30d");
        expect(formatDuration(5400, WITHOUT_SECONDS)).toBe("1h 30m");
    });

    it("shows zero in the smallest unit", () => {
        expect(formatDuration(0, WITHOUT_SECONDS)).toBe("0m");
    });

    it("shows nothing without a value", () => {
        expect(formatDuration(null, WITHOUT_SECONDS)).toBe("");
    });

    it("rounds a fractional value to whole seconds", () => {
        expect(formatDuration(61.5, WITH_SECONDS)).toBe("1m 2s");
    });
});

describe("parseDuration", () => {
    it("reads units by symbol or by name", () => {
        expect(parseDuration("1d 4h", WITHOUT_SECONDS)).toBe(100800);
        expect(parseDuration("1 hour 30 min", WITHOUT_SECONDS)).toBe(5400);
    });

    it("counts a bare number in the smallest visible unit", () => {
        expect(parseDuration("90", WITHOUT_SECONDS)).toBe(90 * 60);
        expect(parseDuration("90", WITH_SECONDS)).toBe(90);
    });

    it("returns null for empty text", () => {
        expect(parseDuration("  ", WITHOUT_SECONDS)).toBeNull();
    });

    it("returns NaN for text it cannot read", () => {
        expect(parseDuration("x", WITHOUT_SECONDS)).toBeNaN();
        expect(parseDuration("5 weeks", WITHOUT_SECONDS)).toBeNaN();
        expect(parseDuration("10s", WITHOUT_SECONDS)).toBeNaN();
    });
});

describe("splitDuration and joinDuration", () => {
    it("split a duration into the visible units and join it back", () => {
        const parts = splitDuration(90061, WITH_SECONDS);

        expect(parts).toEqual({ days: 1, hours: 1, minutes: 1, seconds: 1 });
        expect(joinDuration(parts)).toBe(90061);
    });
});

describe("hasSecondsPart", () => {
    it("is true only for a duration that is not whole minutes", () => {
        expect(hasSecondsPart(90)).toBe(true);
        expect(hasSecondsPart(120)).toBe(false);
        expect(hasSecondsPart(null)).toBe(false);
    });
});

describe("getListedValues", () => {
    it("adds a stored amount that is larger than the list", () => {
        expect(getListedValues("hours", 5)).toHaveLength(24);
        expect(getListedValues("days", 400).at(-1)).toBe(400);
    });
});
