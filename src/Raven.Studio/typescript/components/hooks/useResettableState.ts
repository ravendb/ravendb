import { useState } from "react";

export function useResettableState<T>(initialValue: T, resetKeys: readonly unknown[]): [T, (value: T) => void] {
    const [state, setState] = useState({ value: initialValue, resetKeys });

    const isCurrent =
        state.resetKeys.length === resetKeys.length &&
        state.resetKeys.every((key, index) => Object.is(key, resetKeys[index]));

    const setValue = (value: T) => setState({ value, resetKeys });

    return [isCurrent ? state.value : initialValue, setValue];
}
