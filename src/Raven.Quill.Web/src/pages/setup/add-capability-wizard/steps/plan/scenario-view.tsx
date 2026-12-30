import { useRef, useState, type ReactNode } from "react";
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
import { DataRuleStep, type DataRuleStatus } from "@/pages/setup/add-capability-wizard/steps/plan/data-rule-step";
import { canStartTurn, startAgent } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-session";
import {
    PLAN_VIEW,
    selectScenarioName,
    toDraftKey,
    useAgentPlannerStore,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-store";
import type {
    DataRule,
    ScenarioAnswers,
    ScenarioDraft,
    ScenarioKey,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import {
    createScenarioAnswersSchema,
    createScenarioDraft,
    isRefusedName,
    type NameRefusal,
    DATA_RULE_STEP,
    isDataRuleAccepted,
    SCENARIO_QUESTION_FIELDS,
    SCENARIO_QUESTION_TITLES,
    toDataRule,
} from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { PlannerBreadcrumb } from "@/pages/setup/planner/planner-breadcrumb";
import { PlannerBuildButton } from "@/pages/setup/planner/planner-build-button";

const BUILD_WAIT_ID = "scenario-build-wait";

export function ScenarioView({ scenarioKey }: { scenarioKey: ScenarioKey }) {
    const showView = useAgentPlannerStore((state) => state.showView);
    const suggested = useAgentPlannerStore(
        (state) => state.scenarios?.find((scenario) => scenario.title === scenarioKey) ?? null,
    );
    const scenarioName = useAgentPlannerStore((state) =>
        scenarioKey === null ? null : selectScenarioName(state, scenarioKey),
    );
    const title = scenarioName ?? "Describe your own agent";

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
                        ? "Filled in from the scenario. Change what is wrong, then accept the data access rule."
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
    const [confirmedAnswers, setConfirmedAnswers] = useState(initialDraft.answers);
    const [acceptedRule, setAcceptedRule] = useState(initialDraft.acceptedRule);
    const [nameRefusal] = useState<NameRefusal | null>(() =>
        initialDraft.refusal?.isNameTaken
            ? { name: initialDraft.answers.name, reason: initialDraft.refusal.reason }
            : null,
    );
    const [openStep, setOpenStep] = useState(() => getInitialOpenStep(initialDraft));
    const [stepToFocus, setStepToFocus] = useState<number | null>(null);
    const [refusalErrors] = useState<FieldErrors<ScenarioAnswers> | undefined>(() =>
        initialDraft.refusal ? { name: { type: "server", message: initialDraft.refusal.reason } } : undefined,
    );
    const ruleRef = useRef<HTMLLIElement>(null);
    const form = useForm<ScenarioAnswers>({
        mode: "onChange",
        defaultValues: initialDraft.answers,
        errors: refusalErrors,
        resolver: (values, context, options) => {
            const { entries, pendingScenarios } = useAgentPlannerStore.getState();
            const schema = createScenarioAnswersSchema({
                planAgentNames: [...Object.keys(entries), ...Object.keys(pendingScenarios)],
                isOwnScenario: suggested === null,
                refusal: nameRefusal,
            });

            return zodResolver(schema)(values, context, options);
        },
    });

    /** The draft keeps the refusal while the name is the refused one, so the name question opens with it again. */
    const saveDraft = (draft: Omit<ScenarioDraft, "refusal">) =>
        saveScenarioDraft(scenarioKey, {
            ...draft,
            refusal: isRefusedName(draft.answers.name, nameRefusal) ? initialDraft.refusal : undefined,
        });

    const confirmAnswer = (step: number, nextConfirmedCount: number) => {
        const field = SCENARIO_QUESTION_FIELDS[step];

        setConfirmedAnswers({ ...confirmedAnswers, [field]: form.getValues(field) });
        saveDraft({ answers: form.getValues(), confirmedCount: nextConfirmedCount, acceptedRule });
    };

    const confirmStep = async (step: number, { shouldGoOn }: { shouldGoOn: boolean }) => {
        const isValid = await form.trigger(SCENARIO_QUESTION_FIELDS[step]);

        if (!isValid) {
            return;
        }

        const nextConfirmedCount = Math.max(confirmedCount, step + 1);
        const hasNextQuestion = shouldGoOn && step + 1 < DATA_RULE_STEP;
        const nextStep = hasNextQuestion ? step + 1 : getWaitingStep(nextConfirmedCount, confirmedAnswers.dataReach);
        confirmAnswer(step, nextConfirmedCount);
        setConfirmedCount(nextConfirmedCount);
        setOpenStep(nextStep);
        setStepToFocus(nextStep === null && !shouldGoOn ? step : null);

        if (nextStep === null && shouldGoOn) {
            ruleRef.current?.focus();
        }
    };

    const goToNextStep = (step: number) => confirmStep(step, { shouldGoOn: true });

    /** Save leaves the other answers as they are, so only a question that still waits for an answer opens. */
    const saveStep = (step: number) => confirmStep(step, { shouldGoOn: false });

    /** The rule is accepted for the person confirmed above it, not for one still being changed there. */
    const acceptRule = async () => {
        const isValid = await form.trigger("dataReach");

        if (!isValid) {
            return;
        }

        const answers = { ...confirmedAnswers, dataReach: form.getValues("dataReach") };
        const nextAcceptedRule = toDataRule(answers);
        const nextStep = openStep === DATA_RULE_STEP ? getWaitingStep(confirmedCount, answers.dataReach) : openStep;
        setConfirmedAnswers(answers);
        setAcceptedRule(nextAcceptedRule);
        saveDraft({ answers, confirmedCount, acceptedRule: nextAcceptedRule });
        setOpenStep(nextStep);
        setStepToFocus(null);
        ruleRef.current?.focus();
    };

    /** A name the server refused is no answer to go back to. */
    const canRevert = (step: number) =>
        step < confirmedCount &&
        !(SCENARIO_QUESTION_FIELDS[step] === "name" && isRefusedName(confirmedAnswers.name, nameRefusal));

    const revertStep = (step: number) => {
        const field = SCENARIO_QUESTION_FIELDS[step];

        form.setValue(field, confirmedAnswers[field]);
        form.clearErrors(field);
    };

    /**
     * A closed answer shows as confirmed, so the answer left open goes back to what was confirmed. With nothing to go
     * back to, it must pass its check and is confirmed as typed.
     */
    const closeOpenAnswer = async () => {
        if (openStep === DATA_RULE_STEP) {
            closeRule();
            return true;
        }

        if (openStep === null || openStep >= confirmedCount) {
            return true;
        }

        if (canRevert(openStep)) {
            revertStep(openStep);
            return true;
        }

        const isValid = await form.trigger(SCENARIO_QUESTION_FIELDS[openStep]);

        if (isValid) {
            confirmAnswer(openStep, confirmedCount);
        }

        return isValid;
    };

    /** The rule stays as typed: a changed one waits to be accepted again. */
    const closeRule = () => {
        const answers = { ...confirmedAnswers, dataReach: form.getValues("dataReach") };
        setConfirmedAnswers(answers);
        saveDraft({ answers, confirmedCount, acceptedRule });
        form.clearErrors("dataReach");
    };

    const openQuestion = async (step: number) => {
        if (!(await closeOpenAnswer())) {
            return;
        }

        setOpenStep(step);
        setStepToFocus(null);
    };

    /**
     * A suggested scenario starts confirmed without a check, so its answers can still fail one at Build. An open
     * answer was confirmed before it was changed, so it keeps its check. Build took the open answer as given, so a
     * valid one is confirmed when another question opens.
     */
    const openFirstInvalidStep = () => {
        const step = SCENARIO_QUESTION_FIELDS.findIndex((field) => form.getFieldState(field).invalid);

        if (step < 0) {
            return;
        }

        if (step !== openStep) {
            const nextConfirmedCount = Math.min(confirmedCount, step);
            setConfirmedCount(nextConfirmedCount);

            if (openStep !== null && !form.getFieldState(SCENARIO_QUESTION_FIELDS[openStep]).invalid) {
                confirmAnswer(openStep, nextConfirmedCount);
            }
        }

        setOpenStep(step);
        setStepToFocus(null);
    };

    const build = async () => {
        const isValid = await form.trigger();

        if (!isValid) {
            openFirstInvalidStep();
            return;
        }

        const answers = form.getValues();

        // The open answer can have changed whom the agent acts as, and so the rule.
        if (openStep !== null && !isDataRuleAccepted(answers, acceptedRule)) {
            await goToNextStep(openStep);
            return;
        }

        if (!canStartTurn(answers.name.trim())) {
            return;
        }

        if (scenarioKey === null) {
            saveScenarioDraft(null, createScenarioDraft(null));
        }

        await startAgent(answers, suggested);
    };

    const ruleStatus = getDataRuleStatus(openStep, confirmedAnswers, acceptedRule);
    const buildWait = getBuildWait(confirmedCount, ruleStatus);

    return (
        <FormProvider {...form}>
            <div className="flex flex-col gap-4">
                <ol className="flex flex-col divide-y rounded-lg border bg-card">
                    {SCENARIO_QUESTION_FIELDS.slice(0, DATA_RULE_STEP).map((field, step) => (
                        <QuestionStep
                            key={field}
                            step={step}
                            title={SCENARIO_QUESTION_TITLES[field]}
                            isOpen={openStep === step}
                            isConfirmed={step < confirmedCount}
                            shouldFocusChange={stepToFocus === step}
                            onOpen={() => void openQuestion(step)}
                            onSave={() => void saveStep(step)}
                            onNext={() => void goToNextStep(step)}
                        >
                            <QuestionFields step={step} isOwnScenario={suggested === null} />
                        </QuestionStep>
                    ))}
                    <DataRuleStep
                        ref={ruleRef}
                        status={ruleStatus}
                        dataReach={confirmedAnswers.dataReach}
                        onOpen={() => void openQuestion(DATA_RULE_STEP)}
                        onAccept={() => void acceptRule()}
                    />
                </ol>
                <div className="flex flex-wrap items-center justify-end gap-x-2.5 gap-y-2">
                    {buildWait && (
                        <Text as="span" variant="muted" id={BUILD_WAIT_ID}>
                            {buildWait}
                        </Text>
                    )}
                    <PlannerBuildButton
                        label="Build"
                        isPrimary
                        blockReason={buildBlockReason}
                        waitTextId={buildWait ? BUILD_WAIT_ID : undefined}
                        onBuild={() => void build()}
                    />
                </div>
            </div>
        </FormProvider>
    );
}

/** A refusal is about the name, so its question opens first. */
function getInitialOpenStep({ refusal, confirmedCount, answers }: ScenarioDraft): number | null {
    return refusal ? 0 : getWaitingStep(confirmedCount, answers.dataReach);
}

/** The first question that still waits for an answer. A rule that is written waits to be accepted, not answered. */
function getWaitingStep(confirmedCount: number, dataReach: string): number | null {
    if (confirmedCount < DATA_RULE_STEP) {
        return confirmedCount;
    }

    return dataReach.trim() ? null : DATA_RULE_STEP;
}

function getDataRuleStatus(
    openStep: number | null,
    answers: ScenarioAnswers,
    acceptedRule: DataRule | null,
): DataRuleStatus {
    if (openStep === DATA_RULE_STEP) {
        return "open";
    }

    if (isDataRuleAccepted(answers, acceptedRule)) {
        return "accepted";
    }

    return answers.dataReach.trim() ? "waiting" : "ahead";
}

function getBuildWait(confirmedCount: number, ruleStatus: DataRuleStatus): string | null {
    if (confirmedCount < DATA_RULE_STEP) {
        return "Answer the questions first.";
    }

    return ruleStatus === "accepted" ? null : "Accept the data access rule to build.";
}

function QuestionStep({
    step,
    title,
    isOpen,
    isConfirmed,
    shouldFocusChange,
    onOpen,
    onSave,
    onNext,
    children,
}: {
    step: number;
    title: string;
    isOpen: boolean;
    isConfirmed: boolean;
    shouldFocusChange: boolean;
    onOpen: () => void;
    onSave: () => void;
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
                        <div className="flex justify-end gap-2">
                            {isConfirmed && (
                                <Button variant="outline" size="sm" onClick={onSave}>
                                    Save
                                </Button>
                            )}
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
                            <Button
                                variant="outline"
                                size="sm"
                                aria-describedby={titleId}
                                autoFocus={shouldFocusChange}
                                onClick={onOpen}
                            >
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
            return <Text as="span">{answers.name}</Text>;
        case 1:
            return answers.description.trim() ? (
                <Text as="span" className="line-clamp-2">
                    {answers.description}
                </Text>
            ) : (
                <Text as="span" variant="muted">
                    No description
                </Text>
            );
        case 2:
            return <Text as="span">{answers.usedBy}</Text>;
        default:
            return (
                <Text as="span">
                    {answers.actsAs.kind === "nobody" ? "No particular person" : answers.actsAs.collection}
                </Text>
            );
    }
}

function QuestionFields({ step, isOwnScenario }: { step: number; isOwnScenario: boolean }) {
    const { control } = useFormContext<ScenarioAnswers>();

    switch (step) {
        case 0:
            return (
                <FormInput
                    control={control}
                    name="name"
                    label={SCENARIO_QUESTION_TITLES.name}
                    placeholder="e.g. Customer Service Agent"
                    autoComplete="off"
                    autoFocus
                />
            );
        case 1:
            return (
                <FormTextarea
                    control={control}
                    name="description"
                    label={
                        isOwnScenario
                            ? SCENARIO_QUESTION_TITLES.description
                            : `${SCENARIO_QUESTION_TITLES.description} (optional)`
                    }
                    placeholder="e.g. Help customers track their orders and answer questions about products."
                    description="In your own words. It adds only what the questions did not cover."
                    rows={3}
                    autoFocus
                />
            );
        case 2:
            return (
                <FormInput
                    control={control}
                    name="usedBy"
                    label={SCENARIO_QUESTION_TITLES.usedBy}
                    placeholder="e.g. Marketing department"
                    autoComplete="off"
                    autoFocus
                />
            );
        default:
            return <ActsAsField />;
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
                        <FieldLegend>{SCENARIO_QUESTION_TITLES.actsAs}</FieldLegend>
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
                                            autoFocus={field.value.kind === "collection"}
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
                                    <RadioGroupItem
                                        id="acts-as-nobody"
                                        value="nobody"
                                        autoFocus={field.value.kind === "nobody"}
                                    />
                                    <Label htmlFor="acts-as-nobody">
                                        No particular person: every user of the agent sees the same data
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
