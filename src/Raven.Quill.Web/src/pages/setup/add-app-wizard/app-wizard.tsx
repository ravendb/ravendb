import { zodResolver } from "@hookform/resolvers/zod";
import { useEffect, useState } from "react";
import { FormProvider, useForm, useFormContext, useWatch } from "react-hook-form";
import {
    useSetupWizardStore,
    type DraftStoreState,
    type SelectedSourceTable,
} from "@/pages/setup/add-app-wizard/app-wizard-store";
import { type AppFormData, type AppStepId } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import { FormWizard, type WizardCompletion } from "@/components/form/wizard/form-wizard";
import { buildAppSchemaForFlow, getAppFlow, useAppSteps } from "@/pages/setup/add-app-wizard/app-wizard-flow";
import { useNavigate } from "react-router";
import { appRoutes } from "@/lib/app-routes";
import { api } from "@/api/api";
import { stopAgentPlannerTurns } from "@/pages/setup/planner/session/stop-agent-planner-turns";
import { isApiError } from "@/api/http-client";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { preventEnterKeySubmission } from "@/lib/form-utils";
import { invalidateAppQueries } from "@/lib/query-invalidation";
import { toast } from "sonner";
import { Button } from "@/components/shadcn/ui/button";
import {
    Dialog,
    DialogContent,
    DialogDescription,
    DialogFooter,
    DialogHeader,
    DialogTitle,
} from "@/components/shadcn/ui/dialog";
import { CdcPerformanceSection } from "@/pages/apps/cdc-performance-section";
import { VERIFY_CDC_QUERY_KEY } from "@/pages/setup/add-app-wizard/steps/verify/verify-cdc-query";
import { WizardHandledError } from "@/components/form/wizard/wizard-step-error";
import type { RestoredPlannerSession } from "@/pages/setup/add-app-wizard/steps/map/session/planner-slice";

/** The app the wizard is editing, instead of creating a new one. */
export type EditedApp = {
    slug: string;
    /** Schemas the stored mapping references, so discovery reaches beyond the default one. */
    discoverSchemas: string[];
    /** Tables the stored mapping covers, the baseline for the "Selection changed" stepper badge. */
    initialSelectedTables: SelectedSourceTable[];
    /** The plan the stored mapping was applied from, when the plan still stands as it was applied. */
    planner: RestoredPlannerSession | null;
};

export type ResumedDraft = {
    initialStep: AppStepId;
    storeState: DraftStoreState;
};

type AppWizardProps = {
    defaultValues: AppFormData;
    editedApp?: EditedApp;
    resumedDraft?: ResumedDraft;
};

type CreatedApp = { slug: string; name: string };

export function AppWizard({ defaultValues, editedApp, resumedDraft }: AppWizardProps) {
    const resetStore = useSetupWizardStore((state) => state.reset);
    const startEditingApp = useSetupWizardStore((state) => state.startEditingApp);
    const resumeDraft = useSetupWizardStore((state) => state.resumeDraft);
    const restorePlannerSession = useSetupWizardStore((state) => state.restorePlannerSession);
    const navigate = useNavigate();
    const queryClient = useQueryClient();
    const [createdApp, setCreatedApp] = useState<CreatedApp | null>(null);
    // The wizard hands over to a dialog after creating, so the draft outlives the submit that saved it.
    const [isSaved, setIsSaved] = useState(false);
    // Seeded once: a later prop identity change must not discard the operator's work.
    const [editedAppSeed] = useState(() => editedApp);
    const [resumedDraftSeed] = useState(() => resumedDraft);
    const isEditing = editedAppSeed !== undefined;
    const hasAppliedPlan = !!editedAppSeed?.planner;

    const appsQuery = useQuery(api.queries.apps.list());
    const takenSlugs = (appsQuery.data ?? []).map((app) => app.slug).filter((slug) => slug !== editedAppSeed?.slug);

    const form = useForm<AppFormData>({
        mode: "onChange",
        defaultValues,
        resolver: async (values, context, options) => {
            const flow = getAppFlow({
                dataSource: values.dataSource?.source,
                isEditing,
                hasAppliedPlan,
                mapOrigin: useSetupWizardStore.getState().mapOrigin,
            });
            return zodResolver(buildAppSchemaForFlow(flow, takenSlugs))(values, context, options);
        },
    });

    useEffect(() => {
        // A cached dry run must not outlive the session: a reopened wizard would light up
        // "Schema verified" for a run the operator never saw.
        queryClient.removeQueries({ queryKey: VERIFY_CDC_QUERY_KEY });
        resetStore();

        if (editedAppSeed) {
            startEditingApp(editedAppSeed.slug, editedAppSeed.discoverSchemas, editedAppSeed.initialSelectedTables);
        }

        if (editedAppSeed?.planner) {
            restorePlannerSession(editedAppSeed.planner);
        }

        if (resumedDraftSeed) {
            resumeDraft(resumedDraftSeed.storeState);
        }

        return () => {
            queryClient.removeQueries({ queryKey: VERIFY_CDC_QUERY_KEY });
            resetStore();
        };
    }, [editedAppSeed, resumedDraftSeed, queryClient, resetStore, restorePlannerSession, resumeDraft, startEditingApp]);

    const provisionMutation = useMutation({
        mutationFn: async (formValues: AppFormData) => {
            if (isEditing) {
                // Saving an edited app clears its AI Agent plan, and a turn still ending there would write it back.
                await stopAgentPlannerTurns(formValues.externalConnection.slug);
            }

            return await api.services.setup.provision({
                appName: formValues.externalConnection.appName,
                slug: formValues.externalConnection.slug,
                updateExisting: isEditing,
            });
        },
        onSuccess: async (result, formValues) => {
            setIsSaved(true);

            if (editedAppSeed) {
                await invalidateAppQueries(queryClient, result.slug);
                toast.success(`App ${result.slug} updated`);
                navigate(appRoutes.app(result.slug, "data-source"));
                return;
            }

            await invalidateAppQueries(queryClient);
            toast.success(`App ${result.slug} created`);
            setCreatedApp({ slug: result.slug, name: formValues.externalConnection.appName });
        },
        onError: (error) => {
            const message = error instanceof Error ? error.message.split("\n")[0] : "Could not save app.";
            // 400 = invalid/reserved slug, 409 = slug already taken. Pinned to the slug field so it
            // shows when the operator navigates back to the connect step.
            if (isApiError(error) && (error.status === 400 || error.status === 409)) {
                form.setError("externalConnection.slug", { type: "server", message });
            }
            toast.error(message);
        },
    });

    // An action rather than a plain submit: the last step's own work (applying the plan, or the mapping)
    // has to run before the app is provisioned from it.
    const completion: WizardCompletion = {
        ...(isEditing ? EDIT_COMPLETION : CREATE_COMPLETION),
        type: "action",
        onComplete: () =>
            form.handleSubmit(async (values) => {
                // The mutation reports its own failure, so the wizard does not alert about it again.
                await provisionMutation.mutateAsync(values).catch((error: unknown) => {
                    throw new WizardHandledError(error);
                });
            })(),
    };

    return (
        <FormProvider {...form}>
            <form onSubmit={(event) => event.preventDefault()} onKeyDown={preventEnterKeySubmission} className="h-full">
                <AppWizardBody
                    cancel={() =>
                        navigate(
                            editedAppSeed ? appRoutes.app(editedAppSeed.slug, "data-source") : appRoutes.dashboard(),
                        )
                    }
                    completion={completion}
                    initialStep={resumedDraftSeed?.initialStep}
                    isEditing={isEditing}
                    hasAppliedPlan={hasAppliedPlan}
                    isSaved={isSaved}
                />
            </form>
            <AppCreatedDialog
                app={createdApp}
                onContinue={() => createdApp && navigate(appRoutes.addCapability(createdApp.slug, "agent"))}
            />
        </FormProvider>
    );
}

const CREATE_COMPLETION = {
    label: "Create app & continue",
    busyLabel: "Creating app...",
};

const EDIT_COMPLETION = {
    label: "Save changes",
    busyLabel: "Saving changes...",
};

function AppCreatedDialog({ app, onContinue }: { app: CreatedApp | null; onContinue: () => void }) {
    return (
        <Dialog open={app !== null} onOpenChange={(open) => !open && onContinue()}>
            {app && (
                <DialogContent className="sm:max-w-xl" showCloseButton={false}>
                    <DialogHeader>
                        <DialogTitle>App &ldquo;{app.name}&rdquo; created</DialogTitle>
                        <DialogDescription>
                            We&rsquo;re syncing your data in the background. This can take a while, and you don&rsquo;t
                            have to wait for it to finish.
                        </DialogDescription>
                    </DialogHeader>
                    <CdcPerformanceSection slug={app.slug} title="Sync progress" />
                    <DialogFooter>
                        <Button onClick={onContinue}>Continue</Button>
                    </DialogFooter>
                </DialogContent>
            )}
        </Dialog>
    );
}

function AppWizardBody({
    cancel,
    completion,
    initialStep,
    isEditing,
    hasAppliedPlan,
    isSaved,
}: {
    cancel: () => void;
    completion: WizardCompletion;
    initialStep?: AppStepId;
    isEditing: boolean;
    hasAppliedPlan: boolean;
    isSaved: boolean;
}) {
    const steps = useAppSteps();
    const { control } = useFormContext<AppFormData>();

    const dataSource = useWatch({
        control,
        name: "dataSource.source",
    });

    const mapOrigin = useSetupWizardStore((state) => state.mapOrigin);
    const flow = getAppFlow({ dataSource, isEditing, hasAppliedPlan, mapOrigin });

    return (
        <FormWizard
            steps={steps}
            flow={flow}
            initialStep={initialStep}
            cancel={cancel}
            completion={completion}
            isSaved={isSaved}
        />
    );
}
