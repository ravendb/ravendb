import { MessageSquare, RotateCcw } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { ConfirmDialog } from "@/components/shadcn/ui/confirm-dialog";
import { Spinner } from "@/components/shadcn/ui/spinner";

export function PlannerHeaderButtons({
    isChatOpen,
    isWorking,
    canStartOver,
    startOverDescription,
    onOpenChat,
    onStartOver,
}: {
    isChatOpen: boolean;
    isWorking: boolean;
    canStartOver: boolean;
    startOverDescription: string;
    onOpenChat: () => void;
    onStartOver: () => void;
}) {
    return (
        <div className="flex items-center gap-2">
            {!isChatOpen && (
                <Button variant="outline" size="sm" onClick={onOpenChat}>
                    {isWorking ? (
                        <Spinner className="text-primary-strong" data-icon="inline-start" />
                    ) : (
                        <MessageSquare data-icon="inline-start" />
                    )}
                    Chat
                </Button>
            )}
            <ConfirmDialog
                trigger={
                    <Button variant="outline" size="sm" disabled={!canStartOver}>
                        <RotateCcw data-icon="inline-start" />
                        Start over
                    </Button>
                }
                variant="destructive"
                icon={null}
                title="Start over?"
                description={startOverDescription}
                confirmLabel="Start over"
                onConfirm={onStartOver}
            />
        </div>
    );
}
