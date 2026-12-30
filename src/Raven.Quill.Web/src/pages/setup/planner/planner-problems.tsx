import { CircleX } from "lucide-react";
import { Text } from "@/components/typography";
import { cn } from "@/lib/utils";

export function PlannerProblems({ problems, className }: { problems: string[]; className?: string }) {
    if (problems.length === 0) {
        return null;
    }

    return (
        <ul className={cn("flex flex-col gap-1.5 rounded-md bg-badge-destructive-bg px-2.5 py-2", className)}>
            {problems.map((problem, index) => (
                <li key={index} className="flex items-start gap-2">
                    <CircleX className="mt-0.5 size-3.5 shrink-0 text-badge-destructive-fg" aria-hidden="true" />
                    <Text as="span">{problem}</Text>
                </li>
            ))}
        </ul>
    );
}
