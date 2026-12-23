import { ArrowRight, Bot, Folder } from "lucide-react";
import type { AiAgentPlannerCollection } from "@/api/generated/server-api";
import { Text } from "@/components/typography";
import { formatCount } from "@/lib/format";

const SHOWN_COLLECTION_COUNT = 4;

/** Widths of the stand-in lines of the agents the planner has yet to suggest, in percent. */
const AGENT_LINE_WIDTHS = [72, 56, 64];

export function AgentPlannerFigure({ collections }: { collections: AiAgentPlannerCollection[] }) {
    const shown = collections.slice(0, SHOWN_COLLECTION_COUNT);
    const hiddenCount = collections.length - shown.length;

    return (
        <figure
            aria-label={`The planner reads the shape of ${formatCount(collections.length, "collection")} and suggests agents`}
            className="grid grid-cols-[minmax(0,1fr)_auto_minmax(0,1fr)] items-center gap-4"
        >
            <div className="flex flex-col gap-2 rounded-xl border bg-card p-3 shadow-lifted">
                <Text as="span" variant="caption">
                    Your collections
                </Text>
                {shown.map((collection) => (
                    <div key={collection.name} className="flex items-center gap-2 rounded-md bg-surface2 px-2.5 py-1.5">
                        <Folder className="size-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
                        <Text as="span" variant="code" className="truncate">
                            {collection.name}
                        </Text>
                    </div>
                ))}
                {hiddenCount > 0 && (
                    <Text as="span" variant="caption">
                        and {formatCount(hiddenCount, "more collection")}
                    </Text>
                )}
            </div>
            <ArrowRight className="size-4 text-muted-foreground" aria-hidden="true" />
            <div className="flex flex-col gap-2 rounded-xl border bg-card p-3 shadow-lifted">
                <Text as="span" variant="caption">
                    Suggested agents
                </Text>
                {AGENT_LINE_WIDTHS.map((width) => (
                    <div
                        key={width}
                        aria-hidden="true"
                        className="flex items-center gap-2 rounded-md border px-2.5 py-2"
                    >
                        <Bot className="size-3.5 shrink-0 text-primary-strong" />
                        <span className="h-2 rounded-sm bg-muted" style={{ width: `${width}%` }} />
                    </div>
                ))}
            </div>
        </figure>
    );
}
