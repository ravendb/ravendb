import { act, renderHook } from "@testing-library/react";
import { useDebouncedValue } from "./useDebouncedValue";

describe("useDebouncedValue", () => {
    beforeEach(() => jest.useFakeTimers());
    afterEach(() => jest.useRealTimers());

    it("gives the last value only after it stopped changing for the delay", () => {
        const { result, rerender } = renderHook(({ value }) => useDebouncedValue(value, 300), {
            initialProps: { value: 600 },
        });

        rerender({ value: 620 });
        act(() => jest.advanceTimersByTime(200));
        rerender({ value: 640 });
        act(() => jest.advanceTimersByTime(200));
        expect(result.current).toBe(600);

        act(() => jest.advanceTimersByTime(100));
        expect(result.current).toBe(640);
    });
});
