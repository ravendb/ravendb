import { useId, type ReactNode } from "react";
import { Heading, Text } from "@/components/typography";

export function PlanSection({
    title,
    count,
    status,
    children,
}: {
    title: string;
    count: number;
    status?: ReactNode;
    children: ReactNode;
}) {
    const titleId = useId();

    return (
        <section aria-labelledby={titleId} className="flex flex-col gap-2">
            <div className="flex min-h-6 flex-wrap items-baseline gap-x-2 gap-y-1">
                <Heading as="h3" variant="label" id={titleId}>
                    {title}
                </Heading>
                <Text as="span" variant="caption" className="tabular-nums">
                    {count}
                </Text>
                {status && <div className="ml-auto">{status}</div>}
            </div>
            <div className="flex flex-col gap-2.5">{children}</div>
        </section>
    );
}
