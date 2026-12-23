import type { HTMLAttributes, KeyboardEvent, Ref } from "react";
import { moveFocusWithinColumns } from "@/components/form/column-picker-focus";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

// Ported from Studio's ColumnPicker: side-by-side lists of numbers, one per unit, moved through with the arrow keys.

type ColumnPickerMenuProps = HTMLAttributes<HTMLDivElement> & {
    ref?: Ref<HTMLDivElement>;
};

export function ColumnPickerMenu({ children, className, onKeyDown, ...rest }: ColumnPickerMenuProps) {
    function handleKeyDown(event: KeyboardEvent<HTMLDivElement>) {
        if (moveFocusWithinColumns(event)) {
            event.preventDefault();
            return;
        }

        onKeyDown?.(event);
    }

    return (
        <div
            className={cn(
                "absolute top-[calc(100%+2px)] left-0 z-50 flex w-max min-w-60 overflow-hidden rounded-lg bg-popover text-popover-foreground shadow-md ring-1 ring-foreground/10",
                className,
            )}
            onKeyDown={handleKeyDown}
            {...rest}
        >
            {children}
        </div>
    );
}

type ColumnPickerColumnProps = {
    label: string;
    values: number[];
    currentValue: number | null;
    onPick: (value: number) => void;
};

export function ColumnPickerColumn({ label, values, currentValue, onPick }: ColumnPickerColumnProps) {
    return (
        <div className="min-w-16 flex-1 not-last:border-r">
            <Text variant="caption" as="div" className="px-1 pt-1.5 pb-0.5 text-center">
                {label}
            </Text>
            <ul
                ref={centerPressedOption}
                className="no-scrollbar max-h-40 overflow-y-auto p-1"
                aria-label={label}
                tabIndex={-1}
            >
                {values.map((value) => (
                    <li key={value}>
                        <button
                            type="button"
                            tabIndex={-1}
                            className="block w-full rounded-md py-1 text-center hover:bg-muted focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring aria-pressed:bg-primary/10 aria-pressed:text-primary"
                            aria-pressed={value === currentValue}
                            onClick={() => onPick(value)}
                        >
                            <Text as="span">{value}</Text>
                        </button>
                    </li>
                ))}
            </ul>
        </div>
    );
}

// Shows the current value in the middle of its list when the menu opens, so it is not hidden below the fold.
function centerPressedOption(list: HTMLUListElement | null) {
    const option = list?.querySelector<HTMLElement>('[aria-pressed="true"]');

    if (list && option) {
        list.scrollTop = option.offsetTop - list.clientHeight / 2 + option.clientHeight / 2;
    }
}
