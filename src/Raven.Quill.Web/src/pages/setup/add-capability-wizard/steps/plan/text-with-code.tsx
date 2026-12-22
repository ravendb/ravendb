import { InlineCode } from "@/components/data/inline-code";
import { cn } from "@/lib/utils";

export function TextWithCode({ text, codeClassName }: { text: string; codeClassName?: string }) {
    const parts = text.split(/`([^`\n]+)`/);

    return parts.map((part, index) =>
        index % 2 === 1 ? (
            <InlineCode key={index} className={cn("text-xs", codeClassName)}>
                {part}
            </InlineCode>
        ) : (
            part
        ),
    );
}
