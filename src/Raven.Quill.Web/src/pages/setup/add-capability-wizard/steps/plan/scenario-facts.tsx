import { Fragment, type ReactNode } from "react";
import { Database, MessageSquare, Users, type LucideIcon } from "lucide-react";
import type { ProposedScenario } from "@/api/generated/server-api";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/shadcn/ui/tooltip";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

export function ScenarioFacts({ scenario }: { scenario: ProposedScenario }) {
    return (
        <>
            {(scenario.usedBy || scenario.exampleQuestions.length > 0) && (
                <div className="flex flex-wrap items-start gap-x-5 gap-y-1.5">
                    {scenario.usedBy && (
                        <Fact icon={Users} label="For" className="shrink-0">
                            <Text as="span" className="text-text-soft">
                                {scenario.usedBy}
                            </Text>
                        </Fact>
                    )}
                    {scenario.exampleQuestions.length > 0 && (
                        <Fact icon={MessageSquare} label="People ask" className="flex-[1_1_16rem]">
                            <Text as="span">
                                <Text as="span" variant="muted">
                                    e.g.{" "}
                                </Text>
                                {scenario.exampleQuestions.map((question, index) => (
                                    <Fragment key={question}>
                                        {index > 0 && (
                                            <Text as="span" variant="muted">
                                                {" or "}
                                            </Text>
                                        )}
                                        {question}
                                    </Fragment>
                                ))}
                            </Text>
                        </Fact>
                    )}
                </div>
            )}
            {scenario.collections.length > 0 && (
                <Fact icon={Database} label="Collections">
                    <span className="flex flex-wrap gap-1.5">
                        {scenario.collections.map((collection) => (
                            <Text
                                key={collection}
                                as="span"
                                variant="code"
                                className="inline-flex h-5.5 items-center rounded-md border bg-muted px-2"
                            >
                                {collection}
                            </Text>
                        ))}
                    </span>
                </Fact>
            )}
        </>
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
