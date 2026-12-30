import { useEffect, useEffectEvent, useState, type ReactNode } from "react";
import { useStickToBottom } from "@/hooks/use-stick-to-bottom";
import { cn } from "@/lib/utils";

/** Keeps the newest message in view while the operator stays at the bottom. */
export function PlannerTranscriptScroller({
    latestReplyId,
    children,
}: {
    latestReplyId: string | undefined;
    children: ReactNode;
}) {
    const { scrollRef, contentRef, onScroll, follow } = useStickToBottom<HTMLDivElement, HTMLDivElement>();
    const [isScrolledDown, setIsScrolledDown] = useState(false);
    const followNewTurn = useEffectEvent(follow);

    // A turn the operator just started is followed, wherever they had scrolled to.
    useEffect(() => {
        followNewTurn();
    }, [latestReplyId]);

    return (
        <div
            ref={scrollRef}
            className={cn(
                "flex min-h-0 flex-1 flex-col overflow-y-auto px-4 pt-5 pb-3",
                isScrolledDown && "mask-t-from-[calc(100%-3rem)]",
            )}
            onScroll={(event) => {
                onScroll(event);
                setIsScrolledDown(event.currentTarget.scrollTop > 0);
            }}
        >
            <div ref={contentRef} className="flex w-full flex-col gap-4">
                {children}
            </div>
        </div>
    );
}
