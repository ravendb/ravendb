import type { KeyboardEvent } from "react";

// Keyboard focus for the lists of a ColumnPickerMenu, kept apart from the components for fast refresh.

const PAGE_JUMP = 5;

export function focusFirstColumn(menu: HTMLElement | null) {
    focusColumn(getOptionColumns(menu)[0]);
}

function getOptionColumns(menu: HTMLElement | null): HTMLButtonElement[][] {
    return Array.from(menu?.querySelectorAll("ul") ?? [], (list) => Array.from(list.querySelectorAll("button")));
}

function focusColumn(column: HTMLButtonElement[] | undefined) {
    (column?.find((option) => option.getAttribute("aria-pressed") === "true") ?? column?.[0])?.focus();
}

export function moveFocusWithinColumns(event: KeyboardEvent<HTMLDivElement>): boolean {
    const columns = getOptionColumns(event.currentTarget);
    const columnIndex = columns.findIndex((column) => column.includes(event.target as HTMLButtonElement));

    if (columnIndex === -1) {
        return false;
    }

    const column = columns[columnIndex];
    const optionIndex = column.indexOf(event.target as HTMLButtonElement);

    switch (event.key) {
        case "ArrowUp":
            column[Math.max(0, optionIndex - 1)].focus();
            return true;
        case "ArrowDown":
            column[Math.min(column.length - 1, optionIndex + 1)].focus();
            return true;
        case "PageUp":
            column[Math.max(0, optionIndex - PAGE_JUMP)].focus();
            return true;
        case "PageDown":
            column[Math.min(column.length - 1, optionIndex + PAGE_JUMP)].focus();
            return true;
        case "Home":
            column[0].focus();
            return true;
        case "End":
            column[column.length - 1].focus();
            return true;
        case "ArrowLeft":
            focusColumn(columns[columnIndex - 1] ?? column);
            return true;
        case "ArrowRight":
            focusColumn(columns[columnIndex + 1] ?? column);
            return true;
        default:
            return false;
    }
}
