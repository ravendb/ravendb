import { useState } from "react";

export function useResettableState<T>(initialValue: T, resetKeys: readonly unknown[]): [T, (value: T) => void] {
    const [state, setState] = useState({ value: initialValue, resetKeys });

    const isCurrent = haveSameKeys(state.resetKeys, resetKeys);
    if (!isCurrent) {
        setState({ value: initialValue, resetKeys });
    }

    const setValue = (value: T) => setState({ value, resetKeys });

    return [isCurrent ? state.value : initialValue, setValue];
}

function haveSameKeys(keys: readonly unknown[], otherKeys: readonly unknown[]) {
    return keys.length === otherKeys.length && keys.every((key, index) => Object.is(key, otherKeys[index]));
}
