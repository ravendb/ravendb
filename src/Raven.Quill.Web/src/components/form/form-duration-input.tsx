import { useId, useState, type ReactNode } from "react";
import { type FieldPath, type FieldValues, type UseControllerProps, useController } from "react-hook-form";
import { FormFieldLabel } from "@/components/form/form-field-label";
import { Field, FieldDescription } from "@/components/shadcn/ui/field";
import { Input } from "@/components/shadcn/ui/input";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/shadcn/ui/select";

const DURATION_UNITS = [
    { value: "seconds", label: "Seconds", seconds: 1 },
    { value: "minutes", label: "Minutes", seconds: 60 },
    { value: "hours", label: "Hours", seconds: 60 * 60 },
    { value: "days", label: "Days", seconds: 24 * 60 * 60 },
] as const;

export type DurationUnit = (typeof DURATION_UNITS)[number]["value"];

function getUnitSeconds(unit: DurationUnit) {
    return DURATION_UNITS.find((candidate) => candidate.value === unit)?.seconds ?? 1;
}

/** The largest unit that shows the stored duration as a whole number, so "7200" opens as "2 Hours". */
function getInitialUnit(totalSeconds: number | null, defaultUnit: DurationUnit): DurationUnit {
    if (!totalSeconds) {
        return defaultUnit;
    }

    return DURATION_UNITS.findLast((unit) => totalSeconds % unit.seconds === 0)?.value ?? "seconds";
}

type FormDurationInputProps<
    TFieldValues extends FieldValues,
    TName extends FieldPath<TFieldValues>,
> = UseControllerProps<TFieldValues, TName> & {
    className?: string;
    defaultUnit?: DurationUnit;
    description?: ReactNode;
    disabled?: boolean;
    label?: ReactNode;
    placeholder?: string;
};

/** Edits a duration stored as whole seconds, as an amount and a unit. */
export function FormDurationInput<TFieldValues extends FieldValues, TName extends FieldPath<TFieldValues>>({
    className,
    control,
    defaultUnit = "hours",
    defaultValue,
    description,
    disabled,
    label,
    name,
    placeholder,
}: FormDurationInputProps<TFieldValues, TName>) {
    const generatedId = useId();
    const {
        field: { onBlur, onChange, ref, value },
        fieldState: { error, invalid },
        formState,
    } = useController({
        control,
        defaultValue,
        name,
    });
    const totalSeconds = typeof value === "number" ? value : null;
    const [unit, setUnit] = useState(() => getInitialUnit(totalSeconds, defaultUnit));
    const unitSeconds = getUnitSeconds(unit);
    const amount = totalSeconds == null ? null : totalSeconds / unitSeconds;
    const isDisabled = disabled || formState.isSubmitting;

    function changeAmount(text: string) {
        onChange(text === "" ? null : Math.round(Number(text) * unitSeconds));
    }

    function changeUnit(text: string) {
        const nextUnit = DURATION_UNITS.find((candidate) => candidate.value === text);

        if (!nextUnit) {
            return;
        }

        setUnit(nextUnit.value);

        if (amount != null) {
            onChange(Math.round(amount * nextUnit.seconds));
        }
    }

    return (
        <Field className={className} data-invalid={invalid}>
            <FormFieldLabel htmlFor={generatedId} label={label} />
            <div className="flex items-center gap-2">
                <Input
                    id={generatedId}
                    ref={ref}
                    type="number"
                    min={0}
                    placeholder={placeholder}
                    value={amount ?? ""}
                    onChange={(event) => changeAmount(event.target.value)}
                    onBlur={onBlur}
                    disabled={isDisabled}
                    aria-invalid={invalid}
                />
                <Select value={unit} onValueChange={changeUnit} disabled={isDisabled}>
                    <SelectTrigger aria-label="Unit" className="w-32 shrink-0">
                        <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                        {DURATION_UNITS.map((option) => (
                            <SelectItem key={option.value} value={option.value}>
                                {option.label}
                            </SelectItem>
                        ))}
                    </SelectContent>
                </Select>
            </div>
            {error?.message && <FieldDescription className="text-destructive">{error.message}</FieldDescription>}
            {description && <FieldDescription>{description}</FieldDescription>}
        </Field>
    );
}
