import { useId, type ReactNode } from "react";
import { type FieldPath, type FieldValues, type UseControllerProps, useController } from "react-hook-form";
import { DurationPicker } from "@/components/form/duration-picker";
import { FormFieldLabel } from "@/components/form/form-field-label";
import { Field, FieldDescription } from "@/components/shadcn/ui/field";

type FormDurationPickerProps<
    TFieldValues extends FieldValues,
    TName extends FieldPath<TFieldValues>,
> = UseControllerProps<TFieldValues, TName> & {
    className?: string;
    description?: ReactNode;
    disabled?: boolean;
    label?: ReactNode;
    placeholder?: string;
};

/** A duration stored as whole seconds, or null when empty. */
export function FormDurationPicker<TFieldValues extends FieldValues, TName extends FieldPath<TFieldValues>>({
    className,
    control,
    defaultValue,
    description,
    disabled,
    label,
    name,
    placeholder,
    rules,
}: FormDurationPickerProps<TFieldValues, TName>) {
    const generatedId = useId();
    const {
        field: { onBlur, onChange, ref, value },
        fieldState: { error, invalid },
        formState,
    } = useController({
        control,
        defaultValue,
        name,
        rules,
    });

    return (
        <Field className={className} data-invalid={invalid}>
            <FormFieldLabel htmlFor={generatedId} label={label} />
            <DurationPicker
                ref={ref}
                id={generatedId}
                totalSeconds={value ?? null}
                onChange={onChange}
                onBlur={onBlur}
                placeholder={placeholder}
                disabled={disabled || formState.isSubmitting}
                aria-invalid={invalid}
            />
            {error?.message && <FieldDescription className="text-destructive">{error.message}</FieldDescription>}
            {description && <FieldDescription>{description}</FieldDescription>}
        </Field>
    );
}
