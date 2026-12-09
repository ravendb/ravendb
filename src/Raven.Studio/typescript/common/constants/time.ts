export const SECONDS_IN = {
    minute: 60,
    hour: 60 * 60,
    day: 24 * 60 * 60,
    week: 7 * 24 * 60 * 60,
} as const;

export const MS_IN = {
    second: 1000,
    minute: SECONDS_IN.minute * 1000,
    hour: SECONDS_IN.hour * 1000,
    day: SECONDS_IN.day * 1000,
    week: SECONDS_IN.week * 1000,
} as const;
