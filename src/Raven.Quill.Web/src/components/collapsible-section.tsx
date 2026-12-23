import type { ReactNode } from "react";
import { ChevronDown } from "lucide-react";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/shadcn/ui/collapsible";
import { Heading, Text } from "@/components/typography";

export function CollapsibleSection({
    title,
    description,
    errorIcon,
    isOpen,
    onOpenChange,
    children,
}: {
    title: string;
    description: string;
    errorIcon?: ReactNode;
    isOpen: boolean;
    onOpenChange: (isOpen: boolean) => void;
    children: ReactNode;
}) {
    return (
        <Collapsible open={isOpen} onOpenChange={onOpenChange} className="flex flex-col gap-3">
            <CollapsibleTrigger className="group flex w-full items-start justify-between gap-3 text-left">
                <div>
                    <Heading as="h2" variant="section" className="flex items-center gap-1.5">
                        {title}
                        {errorIcon}
                    </Heading>
                    <Text variant="caption" className="mt-1">
                        {description}
                    </Text>
                </div>
                <ChevronDown
                    className="mt-0.5 size-4 shrink-0 text-muted-foreground transition-transform group-data-[state=open]:rotate-180"
                    aria-hidden="true"
                />
            </CollapsibleTrigger>
            <CollapsibleContent className="flex flex-col gap-3">{children}</CollapsibleContent>
        </Collapsible>
    );
}
