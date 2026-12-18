import { useState, type ReactNode } from "react";
import { Files, MessageSquare, Users, type LucideIcon } from "lucide-react";
import type { ProposedScenario } from "@/api/generated/server-api";
import { ExpandableList } from "@/components/data/expandable-list";
import { HoverCard, HoverCardContent, HoverCardTrigger } from "@/components/shadcn/ui/hover-card";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

const COLLAPSED_QUESTION_COUNT = 2;

export function ScenarioFacts({ scenario }: { scenario: ProposedScenario }) {
    return (
        <>
            {(scenario.usedBy || scenario.exampleQuestions.length > 0) && (
                <div className="flex flex-wrap items-start gap-x-5 gap-y-1.5">
                    {scenario.usedBy && (
                        <Fact icon={Users} label="For">
                            <Text as="span" className="text-text-soft">
                                {scenario.usedBy}
                            </Text>
                        </Fact>
                    )}
                    {scenario.exampleQuestions.length > 0 && (
                        <Fact icon={MessageSquare} label="People ask" className="flex-[1_1_16rem]">
                            <FirstExampleQuestion questions={scenario.exampleQuestions} />
                        </Fact>
                    )}
                </div>
            )}
            {scenario.collections.length > 0 && (
                <Fact icon={Files} label="Collections">
                    <CodeChips values={scenario.collections} />
                </Fact>
            )}
        </>
    );
}

export function CodeChips({ values }: { values: string[] }) {
    return (
        <span className="flex flex-wrap gap-1.5">
            {values.map((value) => (
                <Text
                    key={value}
                    as="span"
                    variant="code"
                    className="inline-flex h-5.5 items-center rounded-md border bg-muted px-2"
                >
                    {value}
                </Text>
            ))}
        </span>
    );
}

function FirstExampleQuestion({ questions }: { questions: string[] }) {
    const [firstQuestion, ...otherQuestions] = questions;

    return (
        <Text as="span">
            <Text as="span" variant="muted">
                e.g.{" "}
            </Text>
            {firstQuestion}
            {otherQuestions.length > 0 && (
                <>
                    {" "}
                    <HoverCard openDelay={200}>
                        <HoverCardTrigger asChild>
                            <Text
                                as="span"
                                variant="muted"
                                tabIndex={0}
                                className="cursor-default whitespace-nowrap underline underline-offset-3 hover:text-foreground"
                            >
                                {`+${otherQuestions.length} more`}
                            </Text>
                        </HoverCardTrigger>
                        <HoverCardContent side="bottom" align="start" className="w-auto max-w-sm min-w-56 px-3 py-2.5">
                            <Text as="span" variant="caption">
                                People ask
                            </Text>
                            <ul className="mt-1.5 flex list-disc flex-col gap-1 pl-4 marker:text-muted-foreground">
                                {questions.map((question) => (
                                    <li key={question}>
                                        <Text as="span">{question}</Text>
                                    </li>
                                ))}
                            </ul>
                        </HoverCardContent>
                    </HoverCard>
                    <span className="sr-only">, {otherQuestions.join(", ")}</span>
                </>
            )}
        </Text>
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
            {({ visibleCount }) => (
                <Text as="div">
                    <ul className="flex list-disc flex-col gap-0.5 pl-4 marker:text-muted-foreground">
                        {questions.slice(0, visibleCount).map((question) => (
                            <li key={question}>{question}</li>
                        ))}
                    </ul>
                </Text>
            )}
        </ExpandableList>
    );
}

export function Fact({
    icon: Icon,
    label,
    className,
    children,
}: {
    icon: LucideIcon;
    label: string;
    className?: string;
    children: ReactNode;
}) {
    return (
        <div className={cn("flex min-w-0 items-start gap-2", className)}>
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
