import { act, renderHook } from "@testing-library/react";
import { useResettableState } from "./useResettableState";

describe("useResettableState", () => {
    it("keeps the value while the reset keys stay the same and goes back to the initial value when one changes", () => {
        const { result, rerender } = renderHook(({ query }) => useResettableState(1, [query]), {
            initialProps: { query: "Orders" },
        });

        act(() => result.current[1](3));
        rerender({ query: "Orders" });
        expect(result.current[0]).toBe(3);

        rerender({ query: "Products" });
        expect(result.current[0]).toBe(1);
    });
});
