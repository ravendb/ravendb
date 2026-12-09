import { useEffect, useState } from "react";

export function useDebouncedValue<T>(value: T, delayInMs: number): T {
    const [debouncedValue, setDebouncedValue] = useState(value);

    // The timer must restart after each render that brings a new value, and stop when the component unmounts
    useEffect(() => {
        const timeoutId = setTimeout(() => setDebouncedValue(value), delayInMs);
        return () => clearTimeout(timeoutId);
    }, [value, delayInMs]);

    return debouncedValue;
}
