import { useState, type ReactNode } from "react";
import type { LucideIcon } from "lucide-react";
import type { ProposedScenario } from "@/api/generated/server-api";
import { ExpandableList } from "@/components/data/expandable-list";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

const COLLAPSED_QUESTION_COUNT = 2;

export function ScenarioFacts({ scenario, toolNames }: { scenario: ProposedScenario | null; toolNames?: string[] }) {
    return (
        <>
            {scenario?.description && <Text className="text-text-soft">{scenario.description}</Text>}
            <dl className="mt-1.5">
                {scenario?.usedBy && (
                    <FactRow label="For">
                        <Text as="div">{scenario.usedBy}</Text>
                    </FactRow>
                )}
                {scenario && scenario.exampleQuestions.length > 0 && (
                    <FactRow label="People ask">
                        <QuestionList questions={scenario.exampleQuestions} />
                    </FactRow>
                )}
                {toolNames && (
                    <FactRow label="Query tools">
                        <Text as="div" className={cn(toolNames.length > 0 && "font-mono")}>
                            {toolNames.join(", ") || "None"}
                        </Text>
                    </FactRow>
                )}
                {scenario && scenario.collections.length > 0 && (
                    <FactRow label="Collections">
                        <Text as="div">{scenario.collections.join(", ")}</Text>
                    </FactRow>
                )}
            </dl>
        </>
    );
}

function FactRow({ label, children }: { label: string; children: ReactNode }) {
    return (
        <div className="grid gap-x-3 gap-y-0.5 border-t py-2.5 last:pb-0 sm:grid-cols-[5.5rem_minmax(0,1fr)]">
            <dt>
                <Text as="div" variant="caption" className="leading-5">
                    {label}
                </Text>
            </dt>
            <dd className="min-w-0 wrap-anywhere">{children}</dd>
        </div>
    );
}

export function ExampleQuestions({ questions }: { questions: string[] }) {
    const [isExpanded, setIsExpanded] = useState(false);

    return (
        <ExpandableList
            className="flex flex-col gap-1"
            itemsCount={questions.length}
            collapsedItemsCount={COLLAPSED_QUESTION_COUNT}
            isExpanded={isExpanded}
            setIsExpanded={setIsExpanded}
            toggleClassName="justify-start pl-4"
        >
            {({ visibleCount }) => <QuestionList questions={questions.slice(0, visibleCount)} />}
        </ExpandableList>
    );
}

function QuestionList({ questions }: { questions: string[] }) {
    return (
        <Text as="div">
            <ul className="flex list-disc flex-col gap-1 pl-4 marker:text-muted-foreground">
                {questions.map((question) => (
                    <li key={question}>{question}</li>
                ))}
            </ul>
        </Text>
    );
}

export function Fact({ icon: Icon, label, children }: { icon: LucideIcon; label: string; children: ReactNode }) {
    return (
        <div className="flex min-w-0 items-start gap-2">
            <Tooltip>
                <TooltipTrigger asChild>
                    <span className="flex h-5 shrink-0 items-center">
                        <Icon className="size-4 text-muted-foreground" aria-hidden="true" />
                    </span>
                </TooltipTrigger>
                <TooltipContent>{label}</TooltipContent>
            </Tooltip>
            <span className="sr-only">{label}: </span>
            <div className="flex min-w-0 flex-col gap-0.5">{children}</div>
        </div>
    );
}
