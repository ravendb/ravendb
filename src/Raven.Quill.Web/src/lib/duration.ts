import { SECONDS_IN } from "@/lib/time";

// Ported from Studio's durationPickerUtils, so a duration reads and types the same in both apps.

export type DurationUnit = "days" | "hours" | "minutes" | "seconds";

export type DurationParts = Record<DurationUnit, number>;

const ALL_UNITS: DurationUnit[] = ["days", "hours", "minutes", "seconds"];

const SECONDS_PER_UNIT: Record<DurationUnit, number> = {
    days: SECONDS_IN.day,
    hours: SECONDS_IN.hour,
    minutes: SECONDS_IN.minute,
    seconds: 1,
};

export const DURATION_UNIT_SYMBOLS: Record<DurationUnit, string> = {
    days: "d",
    hours: "h",
    minutes: "m",
    seconds: "s",
};

// The lists stop at a natural rollover; a larger stored amount is added to the end of its list.
const MAX_LISTED_VALUE: Record<DurationUnit, number> = {
    days: 365,
    hours: 23,
    minutes: 59,
    seconds: 59,
};

const UNIT_ALIASES: Record<DurationUnit, string[]> = {
    days: ["d", "day", "days"],
    hours: ["h", "hr", "hrs", "hour", "hours"],
    minutes: ["m", "min", "mins", "minute", "minutes"],
    seconds: ["s", "sec", "secs", "second", "seconds"],
};

export function getVisibleUnits(isSecondsVisible: boolean): DurationUnit[] {
    return isSecondsVisible ? ALL_UNITS : ALL_UNITS.filter((unit) => unit !== "seconds");
}

export function hasSecondsPart(totalSeconds: number | null): boolean {
    return totalSeconds != null && totalSeconds % SECONDS_PER_UNIT.minutes !== 0;
}

export function splitDuration(totalSeconds: number, units: DurationUnit[]): DurationParts {
    const parts: DurationParts = { days: 0, hours: 0, minutes: 0, seconds: 0 };
    let remainingSeconds = Math.max(0, Math.round(totalSeconds));

    for (const unit of units) {
        parts[unit] = Math.floor(remainingSeconds / SECONDS_PER_UNIT[unit]);
        remainingSeconds -= parts[unit] * SECONDS_PER_UNIT[unit];
    }

    return parts;
}

export function joinDuration(parts: DurationParts): number {
    return ALL_UNITS.reduce((total, unit) => total + parts[unit] * SECONDS_PER_UNIT[unit], 0);
}

/** "1d 4h" for 100800 seconds; zero units are left out. */
export function formatDuration(totalSeconds: number | null, units: DurationUnit[]): string {
    if (totalSeconds == null) {
        return "";
    }

    const parts = splitDuration(totalSeconds, units);
    const nonZeroUnits = units.filter((unit) => parts[unit] > 0);
    const shownUnits = nonZeroUnits.length > 0 ? nonZeroUnits : units.slice(-1);

    return shownUnits.map((unit) => `${parts[unit]}${DURATION_UNIT_SYMBOLS[unit]}`).join(" ");
}

/**
 * Reads typed text such as "1d 4h", "2 hours 30 min" or "90" (a bare number counts in the smallest visible unit).
 * Returns null for empty text and NaN for text it cannot read.
 */
export function parseDuration(text: string, units: DurationUnit[]): number | null {
    const normalizedText = text.trim().toLowerCase();

    if (normalizedText === "") {
        return null;
    }

    const tokenPattern = /(\d+)\s*([^\d\s.,]*)/g;
    const leftover = normalizedText.replace(tokenPattern, "");

    if (!/^[\s.,]*$/.test(leftover)) {
        return NaN;
    }

    const tokens = [...normalizedText.matchAll(tokenPattern)];
    const isSingleBareNumber = tokens.length === 1 && tokens[0][2] === "";
    let totalSeconds = 0;

    for (const [, amount, unitText] of tokens) {
        const unit = isSingleBareNumber ? units.at(-1) : findUnit(unitText, units);

        if (!unit) {
            return NaN;
        }

        totalSeconds += Number(amount) * SECONDS_PER_UNIT[unit];
    }

    return totalSeconds;
}

export function getListedValues(unit: DurationUnit, currentValue: number): number[] {
    const maxValue = MAX_LISTED_VALUE[unit];
    const listedValues = Array.from({ length: maxValue + 1 }, (_, value) => value);

    return currentValue > maxValue ? [...listedValues, currentValue] : listedValues;
}

function findUnit(unitText: string, units: DurationUnit[]): DurationUnit | undefined {
    return units.find((unit) => UNIT_ALIASES[unit].includes(unitText));
}
