import { useState, type ReactNode } from "react";
import { zodResolver } from "@hookform/resolvers/zod";
import { useQuery } from "@tanstack/react-query";
import { Check } from "lucide-react";
import { Controller, useForm, useFormContext, FormProvider, type FieldErrors } from "react-hook-form";
import { useParams } from "react-router";
import { api } from "@/api/api";
import type { ProposedScenario } from "@/api/generated/server-api";
import { FormInput } from "@/components/form/form-input";
import { FormTextarea } from "@/components/form/form-textarea";
import { Button } from "@/components/shadcn/ui/button";
import {
    Combobox,
    ComboboxContent,
    ComboboxEmpty,
    ComboboxInput,
    ComboboxItem,
    ComboboxList,
} from "@/components/shadcn/ui/combobox";
import { FieldDescription, FieldLegend, FieldSet } from "@/components/shadcn/ui/field";
import { Label } from "@/components/shadcn/ui/label";
import { RadioGroup, RadioGroupItem } from "@/components/shadcn/ui/radio-group";
import { Heading, Text } from "@/components/typography";
import { cn } from "@/lib/utils";
import { useBuildBlockReason } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-context";
import { AgentPlannerUnsavedBar } from "@/pages/setup/add-capability-wizard/steps/plan/agent-planner-unsaved-bar";
import { canStartTurn, startAgent } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    PLAN_VIEW,
    toDraftKey,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type {
    ScenarioAnswers,
    ScenarioDraft,
    ScenarioKey,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    createScenarioAnswersSchema,
    createScenarioDraft,
    SCENARIO_QUESTION_COUNT,
    SCENARIO_QUESTION_FIELDS,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { PlannerBreadcrumb } from "@/pages/setup/planner/planner-breadcrumb";
import { PlannerBuildButton } from "@/pages/setup/planner/planner-build-button";

const QUESTION_TITLES = [
    "Name and description",
    "Who uses the agent?",
    "As whom does it act?",
    "Which data may it reach, and what must it never show or do?",
];

export function ScenarioView({ scenarioKey }: { scenarioKey: ScenarioKey }) {
    const showView = useAgentPlannerStore((state) => state.showView);
    const suggested = useAgentPlannerStore(
        (state) => state.scenarios?.find((scenario) => scenario.title === scenarioKey) ?? null,
    );
    const title = scenarioKey ?? "Describe your own agent";

    return (
        <div className="mx-auto flex w-full max-w-280 flex-col gap-4 px-4 py-5 2xl:px-7">
            <PlannerBreadcrumb items={[{ label: "Plan", onClick: () => showView(PLAN_VIEW) }]}>
                <span className="text-foreground">{title}</span>
            </PlannerBreadcrumb>
            <div className="flex flex-col gap-1">
                <Heading as="h2" variant="section">
                    {title}
                </Heading>
                <Text variant="muted">
                    {suggested
                        ? "Filled in from the scenario. Change only what is wrong."
                        : "Describe the agent in your own words. The same questions apply."}
                </Text>
            </div>
            <AgentPlannerUnsavedBar />
            {scenarioKey !== null && !suggested ? (
                <Text variant="muted">This scenario is no longer in the plan.</Text>
            ) : (
                <ScenarioQuestions key={toDraftKey(scenarioKey)} scenarioKey={scenarioKey} suggested={suggested} />
            )}
        </div>
    );
}

function ScenarioQuestions({
    scenarioKey,
    suggested,
}: {
    scenarioKey: ScenarioKey;
    suggested: ProposedScenario | null;
}) {
    const savedDraft = useAgentPlannerStore((state) => state.drafts[toDraftKey(scenarioKey)]);
    const saveScenarioDraft = useAgentPlannerStore((state) => state.saveScenarioDraft);
    const buildBlockReason = useBuildBlockReason();
    const [initialDraft] = useState(() => savedDraft ?? createScenarioDraft(suggested));
    const [confirmedCount, setConfirmedCount] = useState(initialDraft.confirmedCount);
    const [openStep, setOpenStep] = useState(() => getInitialOpenStep(initialDraft));
    const [refusalErrors] = useState<FieldErrors<ScenarioAnswers> | undefined>(() =>
        initialDraft.refusal ? { name: { type: "server", message: initialDraft.refusal } } : undefined,
    );
    const form = useForm<ScenarioAnswers>({
        defaultValues: initialDraft.answers,
        errors: refusalErrors,
        resolver: (values, context, options) => {
            const { entries, pendingScenarios } = useAgentPlannerStore.getState();
            const schema = createScenarioAnswersSchema({
                planAgentNames: [...Object.keys(entries), ...Object.keys(pendingScenarios)],
                isOwnScenario: suggested === null,
            });

            return zodResolver(schema)(values, context, options);
        },
    });

    const confirmStep = async (step: number) => {
        const isValid = await form.trigger([...SCENARIO_QUESTION_FIELDS[step]]);

        if (!isValid) {
            return;
        }

        const nextConfirmedCount = Math.max(confirmedCount, step + 1);
        setConfirmedCount(nextConfirmedCount);
        setOpenStep(nextConfirmedCount < SCENARIO_QUESTION_COUNT ? nextConfirmedCount : null);
        saveScenarioDraft(scenarioKey, { answers: form.getValues(), confirmedCount: nextConfirmedCount });
    };

    /** A suggested scenario starts confirmed without a check, so its answers can still fail one at Build. */
    const openFirstInvalidStep = () => {
        const step = SCENARIO_QUESTION_FIELDS.findIndex((fields) =>
            fields.some((field) => form.getFieldState(field).invalid),
        );

        if (step >= 0) {
            setConfirmedCount((count) => Math.min(count, step));
            setOpenStep(step);
        }
    };

    const build = async () => {
        const isValid = await form.trigger();

        if (!isValid) {
            openFirstInvalidStep();
            return;
        }

        const answers = form.getValues();

        if (!canStartTurn(answers.name.trim())) {
            return;
        }

        if (scenarioKey === null) {
            saveScenarioDraft(null, createScenarioDraft(null));
        }

        await startAgent(answers, suggested);
    };

    const canBuild = confirmedCount === SCENARIO_QUESTION_COUNT && openStep === null;

    return (
        <FormProvider {...form}>
            <div className="flex flex-col gap-4">
                <ol className="flex flex-col divide-y rounded-lg border bg-card">
                    {QUESTION_TITLES.map((questionTitle, step) => (
                        <QuestionStep
                            key={questionTitle}
                            step={step}
                            title={questionTitle}
                            isOpen={openStep === step}
                            isConfirmed={step < confirmedCount}
                            onChange={() => setOpenStep(step)}
                            onNext={() => void confirmStep(step)}
                        >
                            <QuestionFields step={step} isOwnScenario={suggested === null} />
                        </QuestionStep>
                    ))}
                </ol>
                {canBuild && (
                    <div className="flex justify-end">
                        <PlannerBuildButton
                            label="Build"
                            isPrimary
                            blockReason={buildBlockReason}
                            onBuild={() => void build()}
                        />
                    </div>
                )}
            </div>
        </FormProvider>
    );
}

/** A refusal is about the name, so its question opens first. */
function getInitialOpenStep(draft: ScenarioDraft): number | null {
    if (draft.refusal) {
        return 0;
    }

    return draft.confirmedCount < SCENARIO_QUESTION_COUNT ? draft.confirmedCount : null;
}

function QuestionStep({
    step,
    title,
    isOpen,
    isConfirmed,
    onChange,
    onNext,
    children,
}: {
    step: number;
    title: string;
    isOpen: boolean;
    isConfirmed: boolean;
    onChange: () => void;
    onNext: () => void;
    children: ReactNode;
}) {
    const titleId = `scenario-question-${step}`;

    return (
        <li
            aria-current={isOpen ? "step" : undefined}
            className="grid grid-cols-[1.5rem_minmax(0,1fr)] gap-3 px-4 py-3.5"
        >
            <StepNumber number={step + 1} isOpen={isOpen} isDone={isConfirmed && !isOpen} />
            <div className="flex min-w-0 flex-col gap-3 pt-0.5">
                {isOpen ? (
                    <>
                        {children}
                        <div className="flex justify-end">
                            <Button size="sm" onClick={onNext}>
                                Next
                            </Button>
                        </div>
                    </>
                ) : (
                    <div className="flex items-center gap-3">
                        <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                            <Text
                                as="span"
                                variant="label"
                                id={titleId}
                                className={cn(!isConfirmed && "text-muted-foreground")}
                            >
                                {title}
                            </Text>
                            {isConfirmed && <QuestionSummary step={step} />}
                        </div>
                        {isConfirmed && (
                            <Button variant="outline" size="sm" aria-describedby={titleId} onClick={onChange}>
                                Change
                            </Button>
                        )}
                    </div>
                )}
            </div>
        </li>
    );
}

function StepNumber({ number, isOpen, isDone }: { number: number; isOpen: boolean; isDone: boolean }) {
    return (
        <span
            aria-hidden="true"
            className={cn(
                "flex size-6 items-center justify-center rounded-full border",
                isOpen && "border-primary bg-primary",
                isDone && "border-transparent bg-badge-success-bg text-badge-success-fg",
            )}
        >
            {isDone ? (
                <Check className="size-3.5" />
            ) : (
                <Text as="span" variant="caption" className={cn("tabular-nums", isOpen && "text-primary-foreground")}>
                    {number}
                </Text>
            )}
        </span>
    );
}

function QuestionSummary({ step }: { step: number }) {
    const { getValues } = useFormContext<ScenarioAnswers>();
    const answers = getValues();

    switch (step) {
        case 0:
            return (
                <>
                    <Text as="span">{answers.name}</Text>
                    {answers.description && (
                        <Text as="span" variant="muted" className="line-clamp-2">
                            {answers.description}
                        </Text>
                    )}
                </>
            );
        case 1:
            return <Text as="span">{answers.usedBy}</Text>;
        case 2:
            return <Text as="span">{answers.actsAs.kind === "nobody" ? "Nobody" : answers.actsAs.collection}</Text>;
        default:
            return <Text as="span">{answers.dataReach}</Text>;
    }
}

function QuestionFields({ step, isOwnScenario }: { step: number; isOwnScenario: boolean }) {
    const { control } = useFormContext<ScenarioAnswers>();

    switch (step) {
        case 0:
            return (
                <FieldSet>
                    <FieldLegend>{QUESTION_TITLES[0]}</FieldLegend>
                    <FormInput
                        control={control}
                        name="name"
                        label="Agent name"
                        placeholder="e.g. Customer Service Agent"
                        autoComplete="off"
                        autoFocus
                    />
                    <FormTextarea
                        control={control}
                        name="description"
                        label={isOwnScenario ? "Description" : "Description (optional)"}
                        placeholder="e.g. Help customers track their orders and answer questions about products."
                        description="In your own words. It adds only what the questions did not cover."
                        rows={3}
                    />
                </FieldSet>
            );
        case 1:
            return (
                <FormInput
                    control={control}
                    name="usedBy"
                    label={QUESTION_TITLES[1]}
                    placeholder="e.g. Marketing department"
                    autoComplete="off"
                    autoFocus
                />
            );
        case 2:
            return <ActsAsField />;
        default:
            return (
                <FormTextarea
                    control={control}
                    name="dataReach"
                    label={QUESTION_TITLES[3]}
                    placeholder="e.g. A customer sees only their own orders. Never show cost prices."
                    rows={3}
                    autoFocus
                />
            );
    }
}

function ActsAsField() {
    const { slug = "" } = useParams();
    const { control, setValue } = useFormContext<ScenarioAnswers>();
    const collectionsQuery = useQuery(api.queries.aiAgentPlanner.collections(slug));
    const collections = collectionsQuery.data?.map((collection) => collection.name) ?? [];

    return (
        <Controller
            control={control}
            name="actsAs"
            render={({ field, fieldState }) => {
                const example = field.value.collection || "Customers";
                const changeActsAs = (actsAs: ScenarioAnswers["actsAs"]) =>
                    setValue("actsAs", actsAs, { shouldDirty: true, shouldValidate: fieldState.invalid });

                return (
                    <FieldSet>
                        <FieldLegend>{QUESTION_TITLES[2]}</FieldLegend>
                        <RadioGroup
                            value={field.value.kind}
                            onValueChange={(kind) =>
                                changeActsAs({ ...field.value, kind: kind as ScenarioAnswers["actsAs"]["kind"] })
                            }
                        >
                            <div className="flex flex-col gap-2">
                                <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
                                    <div className="flex items-center gap-2">
                                        <RadioGroupItem
                                            id="acts-as-collection"
                                            value="collection"
                                            aria-describedby="acts-as-collection-hint"
                                        />
                                        <Label htmlFor="acts-as-collection">A person in a collection</Label>
                                    </div>
                                    <Combobox
                                        items={collections}
                                        value={field.value.collection || null}
                                        onValueChange={(collection: string | null) =>
                                            changeActsAs({ kind: "collection", collection: collection ?? "" })
                                        }
                                    >
                                        <ComboboxInput
                                            aria-label="Collection"
                                            placeholder="Pick a collection"
                                            className="w-64"
                                        />
                                        <ComboboxContent>
                                            <ComboboxEmpty>No collection matches.</ComboboxEmpty>
                                            <ComboboxList>
                                                {(collection: string) => (
                                                    <ComboboxItem key={collection} value={collection}>
                                                        {collection}
                                                    </ComboboxItem>
                                                )}
                                            </ComboboxList>
                                        </ComboboxContent>
                                    </Combobox>
                                </div>
                                <FieldDescription id="acts-as-collection-hint" className="pl-6">
                                    {`Your backend passes the id of that person's document when a conversation starts: the collection name and the primary key, for example ${example}/5.`}
                                </FieldDescription>
                                <div className="flex items-center gap-2">
                                    <RadioGroupItem id="acts-as-nobody" value="nobody" />
                                    <Label htmlFor="acts-as-nobody">
                                        Nobody: the agent only reads data everyone may see
                                    </Label>
                                </div>
                            </div>
                        </RadioGroup>
                        {fieldState.error?.message && (
                            <FieldDescription className="text-destructive">{fieldState.error.message}</FieldDescription>
                        )}
                    </FieldSet>
                );
            }}
        />
    );
}
