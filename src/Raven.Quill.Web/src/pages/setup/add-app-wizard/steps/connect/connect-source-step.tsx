import { useController, useFormContext, useWatch } from "react-hook-form";
import { CARD_LABEL_CLASSES, SELECTED_CARD_CLASSES } from "@/components/form/form-radio-cards";
import { FormInput } from "@/components/form/form-input";
import { GenerateFromNameButton } from "@/components/form/generate-from-name-button";
import type { WizardBodyComponentProps } from "@/components/form/wizard/form-wizard";
import { Field, FieldDescription, FieldLabel } from "@/components/shadcn/ui/field";
import { cn } from "@/lib/utils";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { type AppFormData } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import { PROVIDER_OPTIONS } from "@/pages/setup/add-app-wizard/steps/connect/connect-source-options";
import { ConnectionEditor } from "@/pages/setup/add-app-wizard/steps/connect/connection-editor";
import { TestConnectionButton } from "@/pages/setup/add-app-wizard/steps/connect/test-connection-button";
import { useConnectionSync } from "@/pages/setup/add-app-wizard/steps/connect/use-connection-sync";
import { toSlug } from "@/pages/setup/add-app-wizard/slugify";
import { InputGroupAddon } from "@/components/shadcn/ui/input-group";
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from "@/components/shadcn/ui/tooltip";

export function ConnectSourceStep({ isBusy }: WizardBodyComponentProps) {
    const { control, setValue, getValues } = useFormContext<AppFormData>();
    const isEditingApp = useSetupWizardStore((state) => state.editedAppSlug !== null);
    const { changeProvider } = useConnectionSync();
    const hasEditedSlug = useSetupWizardStore((state) => state.hasEditedSlug);
    const setHasEditedSlug = useSetupWizardStore((state) => state.setHasEditedSlug);

    // The slug follows the app name until the operator types their own, and never on an existing app,
    // where it is already the app's database name.
    const isSlugFollowingName = !hasEditedSlug && !isEditingApp;

    const {
        field: { value },
        fieldState: { error, invalid },
    } = useController({ control, name: "externalConnection.provider" });

    const [appName, slug] = useWatch({
        control,
        name: ["externalConnection.appName", "externalConnection.slug"],
    });

    const isProviderSelected = Boolean(value);

    return (
        <div className="grid gap-5">
            <FormInput
                control={control}
                name="externalConnection.appName"
                label="App name"
                placeholder="e.g. AcmeShop"
                disabled={isBusy}
                afterChange={(event) => {
                    if (isSlugFollowingName) {
                        setValue("externalConnection.slug", toSlug(event.target.value), { shouldValidate: true });
                    }
                }}
            />
            <FormInput
                control={control}
                name="externalConnection.slug"
                label="Public URL slug"
                placeholder="e.g. acme-shop"
                disabled={isBusy || isEditingApp}
                afterChange={(event) =>
                    setHasEditedSlug(event.target.value !== toSlug(getValues("externalConnection.appName")))
                }
                description={
                    isEditingApp
                        ? "Appears in every public embed URL and is the app's database name, so it cannot be changed."
                        : "Appears in every public embed URL and becomes the app's database name. Permanent once the app is created."
                }
                addons={
                    !isEditingApp && (
                        <InputGroupAddon align="inline-end">
                            <GenerateFromNameButton
                                isAlreadyGenerated={slug === toSlug(appName)}
                                alreadyGeneratedTooltip="The slug is already generated from the app name."
                                isBusy={isBusy}
                                onGenerate={() => {
                                    setValue("externalConnection.slug", toSlug(appName), { shouldValidate: true });
                                    setHasEditedSlug(false);
                                }}
                            />
                        </InputGroupAddon>
                    )
                }
            />
            <Field data-invalid={invalid}>
                <FieldLabel>Source database type</FieldLabel>
                <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
                    {PROVIDER_OPTIONS.map((option) => {
                        const isSelected = option.value === value;

                        return (
                            <button
                                key={option.value}
                                type="button"
                                aria-pressed={isSelected}
                                onClick={() => changeProvider(option.value)}
                                disabled={isBusy}
                                className={cn(
                                    "flex items-center gap-3 rounded-lg border bg-background px-4 py-3 transition-colors",
                                    isSelected && SELECTED_CARD_CLASSES,
                                    !isSelected && !isBusy && "hover:bg-accent hover:text-accent-foreground",
                                    isBusy && "cursor-not-allowed opacity-55",
                                )}
                            >
                                {option.icon}
                                <span className={CARD_LABEL_CLASSES}>{option.label}</span>
                            </button>
                        );
                    })}
                </div>
                {error?.message && <FieldDescription className="text-destructive">{error.message}</FieldDescription>}
            </Field>
            <TooltipProvider>
                <Tooltip>
                    <TooltipTrigger asChild>
                        <div className="grid gap-5">
                            <ConnectionEditor isDisabled={isBusy || !isProviderSelected} />
                            <TestConnectionButton disabled={isBusy || !isProviderSelected} />
                        </div>
                    </TooltipTrigger>
                    {!isProviderSelected && !isBusy && (
                        <TooltipContent>
                            Select a source database type to fill in its connection details.
                        </TooltipContent>
                    )}
                </Tooltip>
            </TooltipProvider>
        </div>
    );
}
