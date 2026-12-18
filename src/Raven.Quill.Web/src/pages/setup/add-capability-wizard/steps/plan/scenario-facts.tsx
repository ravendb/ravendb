import { useState, type ReactNode } from "react";
import { Database, MessageSquare, Users, type LucideIcon } from "lucide-react";
import type { ProposedScenario } from "@/api/generated/server-api";
import { ExpandableList } from "@/components/data/expandable-list";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

const COLLAPSED_QUESTION_COUNT = 2;

export function ScenarioFacts({ scenario }: { scenario: ProposedScenario }) {
    return (
        <>
            {scenario.usedBy && (
                <Fact icon={Users} label="For">
                    <Text as="span" className="text-text-soft">
                        {scenario.usedBy}
                    </Text>
                </Fact>
            )}
            {scenario.exampleQuestions.length > 0 && (
                <Fact icon={MessageSquare} label="People ask">
                    <ExampleQuestions questions={scenario.exampleQuestions} />
                </Fact>
            )}
            {scenario.collections.length > 0 && (
                <Fact icon={Database} label="Collections">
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
