import type { ChangeEvent, ReactNode, Ref } from "react";
import { ArrowUp, Square } from "lucide-react";
import { Button } from "@/components/shadcn/ui/button";
import { InputGroup, InputGroupAddon, InputGroupTextarea } from "@/components/shadcn/ui/input-group";
import { isSendMessageKey } from "@/lib/form-utils";

export function PlannerComposerInput({
    ref,
    label,
    placeholder,
    value,
    isWorking,
    canWrite,
    canSendMessage,
    stopLabel,
    chips,
    tools,
    onChange,
    onSend,
    onStop,
}: {
    ref?: Ref<HTMLTextAreaElement>;
    label: string;
    placeholder: string;
    value: string;
    isWorking: boolean;
    /** While the agent works, the operator may still write the next message, to send once it is done. */
    canWrite: boolean;
    canSendMessage: boolean;
    stopLabel: string;
    chips?: ReactNode;
    /** More buttons next to Send, shown while a message can be sent. */
    tools?: ReactNode;
    onChange: (event: ChangeEvent<HTMLTextAreaElement>) => void;
    onSend: () => void;
    onStop: () => void;
}) {
    const canSend = canSendMessage && value.trim() !== "";

    return (
        <InputGroup className="rounded-xl bg-card dark:bg-card">
            {chips && (
                <InputGroupAddon align="block-start" className="flex-wrap gap-1.5">
                    {chips}
                </InputGroupAddon>
            )}
            <InputGroupTextarea
                ref={ref}
                rows={1}
                aria-label={label}
                placeholder={placeholder}
                value={value}
                disabled={!canWrite}
                className="max-h-48 min-h-10 px-3.5"
                onChange={onChange}
                onKeyDown={(event) => {
                    if (isSendMessageKey(event)) {
                        event.preventDefault();

                        if (canSend) {
                            onSend();
                        }
                    }
                }}
            />
            <InputGroupAddon align="block-end" className="gap-2 pt-0">
                {isWorking ? (
                    <Button
                        variant="secondary"
                        size="icon-sm"
                        className="ml-auto"
                        aria-label={stopLabel}
                        onClick={onStop}
                    >
                        <Square className="fill-current" aria-hidden="true" />
                    </Button>
                ) : (
                    canSendMessage && (
                        <>
                            {tools}
                            <Button
                                size="icon-sm"
                                className="ml-auto"
                                aria-label="Send"
                                disabled={!canSend}
                                onClick={onSend}
                            >
                                <ArrowUp aria-hidden="true" />
                            </Button>
                        </>
                    )
                )}
            </InputGroupAddon>
        </InputGroup>
    );
}
