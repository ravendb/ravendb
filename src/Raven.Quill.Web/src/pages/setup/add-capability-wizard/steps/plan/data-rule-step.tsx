import type { Ref } from "react";
import { Check, LockKeyhole } from "lucide-react";
import { useFormContext } from "react-hook-form";
import { FormTextarea } from "@/components/form/form-textarea";
import { Button } from "@/components/shadcn/ui/button";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";
import type { ScenarioAnswers } from "@/pages/setup/add-capability-wizard/steps/plan/session/agent-planner-types";
import { SCENARIO_QUESTION_TITLES } from "@/pages/setup/add-capability-wizard/steps/plan/session/scenario-answers";
import { TextWithCode } from "@/pages/setup/add-capability-wizard/steps/plan/text-with-code";

export type DataRuleStatus = "ahead" | "open" | "waiting" | "accepted";

const TITLE_ID = "scenario-data-rule";

const RULE_ID = "scenario-data-rule-text";

export function DataRuleStep({
    ref,
    status,
    dataReach,
    onOpen,
    onAccept,
}: {
    ref: Ref<HTMLLIElement>;
    status: DataRuleStatus;
    dataReach: string;
    onOpen: () => void;
    onAccept: () => void;
}) {
    const { control } = useFormContext<ScenarioAnswers>();
    const needsAcceptance = status === "open" || status === "waiting";

    return (
        <li
            ref={ref}
            tabIndex={-1}
            aria-label={SCENARIO_QUESTION_TITLES.dataReach}
            aria-current={status === "open" ? "step" : undefined}
            className={cn(
                "grid grid-cols-[1.5rem_minmax(0,1fr)] gap-3 rounded-b-lg px-4 py-3.5 outline-none focus-visible:ring-3 focus-visible:ring-ring/50",
                needsAcceptance && "bg-warning/8 ring-1 ring-badge-warning-border ring-inset",
            )}
        >
            <span
                aria-hidden="true"
                className={cn(
                    "flex size-6 items-center justify-center rounded-full border text-muted-foreground",
                    needsAcceptance && "border-transparent bg-badge-warning-bg text-badge-warning-fg",
                    status === "accepted" && "border-transparent bg-badge-success-bg text-badge-success-fg",
                )}
            >
                <LockKeyhole className="size-3.5" />
            </span>
            <div className="flex min-w-0 flex-col gap-3 pt-0.5">
                {status === "open" ? (
                    <FormTextarea
                        control={control}
                        name="dataReach"
                        label={SCENARIO_QUESTION_TITLES.dataReach}
                        placeholder="e.g. A customer sees only their own orders. Never show cost prices."
                        rows={3}
                        autoFocus
                    />
                ) : (
                    <div className="flex flex-wrap items-center gap-3">
                        <div className="flex min-w-0 flex-[1_1_15rem] flex-col gap-0.5">
                            <Text
                                as="span"
                                variant="label"
                                id={TITLE_ID}
                                className={cn(status === "ahead" && "text-muted-foreground")}
                            >
                                {SCENARIO_QUESTION_TITLES.dataReach}
                            </Text>
                            {status !== "ahead" && (
                                <Text as="span" id={RULE_ID} className="wrap-anywhere">
                                    <TextWithCode
                                        text={dataReach}
                                        codeClassName={cn(needsAcceptance && "bg-foreground/10")}
                                    />
                                </Text>
                            )}
                        </div>
                        {status === "accepted" && (
                            <div className="flex items-center gap-3">
                                <AcceptedMark />
                                <ChangeRuleButton onClick={onOpen} />
                            </div>
                        )}
                    </div>
                )}
                {needsAcceptance && (
                    <div className="flex flex-wrap items-center gap-2">
                        <Text variant="label" className="min-w-0 flex-[1_1_15rem] text-text-soft">
                            This is the agent's data access rule.
                            {status === "waiting" && " Read it before you build."}
                        </Text>
                        {status === "waiting" && <ChangeRuleButton onClick={onOpen} />}
                        <Button
                            size="sm"
                            aria-describedby={status === "waiting" ? `${TITLE_ID} ${RULE_ID}` : undefined}
                            onClick={onAccept}
                        >
                            <Check data-icon="inline-start" />
                            Accept
                        </Button>
                    </div>
                )}
            </div>
        </li>
    );
}

function AcceptedMark() {
    return (
        <Tooltip>
            <TooltipTrigger asChild>
                <span
                    role="img"
                    aria-label="Accepted"
                    className="flex size-7 shrink-0 items-center justify-center rounded-md border border-badge-success-border bg-badge-success-bg text-badge-success-fg"
                >
                    <Check className="size-4" aria-hidden="true" />
                </span>
            </TooltipTrigger>
            <TooltipContent>Accepted</TooltipContent>
        </Tooltip>
    );
}

function ChangeRuleButton({ onClick }: { onClick: () => void }) {
    return (
        <Button variant="outline" size="sm" aria-describedby={TITLE_ID} onClick={onClick}>
            Change
        </Button>
    );
}
