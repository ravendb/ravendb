import { useId, useRef, useState, type FocusEvent, type KeyboardEvent, type Ref } from "react";
import { Clock } from "lucide-react";
import { ColumnPickerColumn, ColumnPickerMenu } from "@/components/form/column-picker";
import { focusFirstColumn } from "@/components/form/column-picker-focus";
import { InputGroup, InputGroupAddon, InputGroupInput } from "@/components/shadcn/ui/input-group";
import {
    formatDuration,
    getListedValues,
    getVisibleUnits,
    hasSecondsPart,
    joinDuration,
    parseDuration,
    splitDuration,
    type DurationUnit,
} from "@/lib/duration";

const DURATION_UNIT_LABELS: Record<DurationUnit, string> = {
    days: "Days",
    hours: "Hours",
    minutes: "Minutes",
    seconds: "Seconds",
};

type DurationPickerProps = {
    totalSeconds: number | null;
    onChange: (totalSeconds: number | null) => void;
    onBlur?: () => void;
    ref?: Ref<HTMLInputElement>;
    id?: string;
    disabled?: boolean;
    placeholder?: string;
    "aria-invalid"?: boolean;
};

/**
 * Ported from Studio's DurationPicker. The duration is typed as text ("1d 4h", "2 hours") or picked from a list
 * per unit. Seconds show only when the stored value has them.
 */
export function DurationPicker({
    totalSeconds,
    onChange,
    onBlur,
    ref,
    id,
    disabled,
    placeholder = "e.g. 1d 4h 5m",
    "aria-invalid": ariaInvalid,
}: DurationPickerProps) {
    const menuId = useId();
    const [hasStoredSeconds, setHasStoredSeconds] = useState(() => hasSecondsPart(totalSeconds));
    const units = getVisibleUnits(hasStoredSeconds);
    const [text, setText] = useState(() => formatDuration(totalSeconds, units));
    const [syncedTotalSeconds, setSyncedTotalSeconds] = useState(totalSeconds);
    const [isOpen, setIsOpen] = useState(false);
    const containerRef = useRef<HTMLDivElement>(null);
    const menuRef = useRef<HTMLDivElement>(null);
    const shouldFocusListOnOpenRef = useRef(false);

    // A value set from outside (a form reset, a loaded agent) replaces the typed text.
    if (totalSeconds !== syncedTotalSeconds) {
        const willShowStoredSeconds = hasStoredSeconds || hasSecondsPart(totalSeconds);
        setHasStoredSeconds(willShowStoredSeconds);
        setSyncedTotalSeconds(totalSeconds);
        setText(formatDuration(totalSeconds, getVisibleUnits(willShowStoredSeconds)));
    }

    const valueParts = splitDuration(syncedTotalSeconds ?? 0, units);

    function changeTotalSeconds(newTotalSeconds: number | null) {
        if (newTotalSeconds !== syncedTotalSeconds) {
            setSyncedTotalSeconds(newTotalSeconds);
            onChange(newTotalSeconds);
        }
    }

    function commitTotalSeconds(newTotalSeconds: number | null) {
        setText(formatDuration(newTotalSeconds, units));
        changeTotalSeconds(newTotalSeconds);
    }

    function commitText() {
        if (text === formatDuration(syncedTotalSeconds, units)) {
            return;
        }

        const parsedTotalSeconds = parseDuration(text, units);
        commitTotalSeconds(Number.isNaN(parsedTotalSeconds) ? syncedTotalSeconds : parsedTotalSeconds);
    }

    function close() {
        commitText();
        setIsOpen(false);
    }

    function changeText(newText: string) {
        setText(newText);
        const parsedTotalSeconds = parseDuration(newText, units);

        if (!Number.isNaN(parsedTotalSeconds)) {
            changeTotalSeconds(parsedTotalSeconds);
        }
    }

    function pickValue(unit: DurationUnit, value: number) {
        commitTotalSeconds(joinDuration({ ...valueParts, [unit]: value }));
    }

    function handleKeyDown(event: KeyboardEvent<HTMLInputElement>) {
        if (event.key === "Enter") {
            event.preventDefault();
            close();
        } else if (event.key === "Escape" && isOpen) {
            event.stopPropagation();
            close();
        } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
            event.preventDefault();

            if (isOpen) {
                focusFirstColumn(menuRef.current);
            } else {
                shouldFocusListOnOpenRef.current = true;
                setIsOpen(true);
            }
        }
    }

    function attachMenu(menu: HTMLDivElement | null) {
        menuRef.current = menu;

        if (menu && shouldFocusListOnOpenRef.current) {
            shouldFocusListOnOpenRef.current = false;
            focusFirstColumn(menu);
        }
    }

    function handleMenuKeyDown(event: KeyboardEvent<HTMLDivElement>) {
        if (event.key === "Escape") {
            event.preventDefault();
            event.stopPropagation();
            containerRef.current?.querySelector("input")?.focus();
            close();
        }
    }

    function handleBlur(event: FocusEvent<HTMLDivElement>) {
        if (!containerRef.current?.contains(event.relatedTarget as Node | null)) {
            close();
            onBlur?.();
        }
    }

    return (
        <div ref={containerRef} className="relative" onBlur={handleBlur}>
            <InputGroup>
                <InputGroupAddon>
                    <Clock aria-hidden="true" />
                </InputGroupAddon>
                <InputGroupInput
                    ref={ref}
                    id={id}
                    role="combobox"
                    value={text}
                    placeholder={placeholder}
                    disabled={disabled}
                    aria-invalid={ariaInvalid}
                    aria-expanded={isOpen}
                    aria-haspopup="dialog"
                    aria-controls={isOpen ? menuId : undefined}
                    autoComplete="off"
                    onChange={(event) => changeText(event.target.value)}
                    onFocus={() => setIsOpen(true)}
                    onClick={() => setIsOpen(true)}
                    onKeyDown={handleKeyDown}
                />
            </InputGroup>
            {isOpen && !disabled && (
                <ColumnPickerMenu
                    ref={attachMenu}
                    id={menuId}
                    role="dialog"
                    aria-label="Choose duration"
                    onMouseDown={(event) => event.preventDefault()}
                    onKeyDown={handleMenuKeyDown}
                >
                    {units.map((unit) => (
                        <ColumnPickerColumn
                            key={unit}
                            label={DURATION_UNIT_LABELS[unit]}
                            values={getListedValues(unit, valueParts[unit])}
                            currentValue={syncedTotalSeconds == null ? null : valueParts[unit]}
                            onPick={(value) => pickValue(unit, value)}
                        />
                    ))}
                </ColumnPickerMenu>
            )}
        </div>
    );
}
