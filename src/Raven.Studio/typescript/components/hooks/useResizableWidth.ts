import useBoolean from "components/hooks/useBoolean";
import { useState, useCallback, useEffect, useRef } from "react";

interface useResizableWidthProps {
    initialWidth: number;
    minWidth: number;
    maxWidth: number;
    placement?: "left" | "right";
}

const KEYBOARD_STEP_IN_PX = 16;

export default function useResizableWidth({
    initialWidth,
    minWidth,
    maxWidth,
    placement = "left",
}: useResizableWidthProps) {
    const [width, setWidth] = useState(initialWidth);
    const { value: isDragging, setValue: setIsDragging } = useBoolean(false);
    const dragStartRef = useRef({
        x: 0,
        width: initialWidth,
    });

    useEffect(() => {
        setWidth(initialWidth);
    }, [initialWidth]);

    const clampWidth = useCallback(
        (value: number) => Math.max(minWidth, Math.min(maxWidth, value)),
        [maxWidth, minWidth]
    );

    const clampedWidth = clampWidth(width);

    const handleMouseDown = useCallback(
        (e: React.MouseEvent) => {
            if (e.button !== 0) {
                return;
            }

            dragStartRef.current = {
                x: e.clientX,
                width: clampedWidth,
            };
            setIsDragging(true);
            e.preventDefault();
        },
        [clampedWidth, setIsDragging]
    );

    const handleMouseMove = useCallback(
        (e: MouseEvent) => {
            if (isDragging) {
                const deltaX = e.clientX - dragStartRef.current.x;
                const newWidth =
                    placement === "left" ? dragStartRef.current.width - deltaX : dragStartRef.current.width + deltaX;

                setWidth(clampWidth(newWidth));
            }
        },
        [clampWidth, isDragging, placement]
    );

    const handleMouseUp = useCallback(() => {
        setIsDragging(false);
    }, []);

    const handleKeyDown = (e: React.KeyboardEvent) => {
        const offset = getKeyboardOffset(e.key);
        if (offset == null) {
            return;
        }

        e.preventDefault();
        setWidth(clampWidth(clampedWidth + (placement === "left" ? -offset : offset)));
    };

    const resetWidth = () => setWidth(initialWidth);

    useEffect(() => {
        if (isDragging) {
            document.addEventListener("mousemove", handleMouseMove);
            document.addEventListener("mouseup", handleMouseUp);
            return () => {
                document.removeEventListener("mousemove", handleMouseMove);
                document.removeEventListener("mouseup", handleMouseUp);
            };
        }
    }, [isDragging, handleMouseMove, handleMouseUp]);

    return {
        width: clampedWidth,
        isDragging,
        handleMouseDown,
        handleKeyDown,
        resetWidth,
    };
}

function getKeyboardOffset(key: string): number | null {
    switch (key) {
        case "ArrowLeft":
            return -KEYBOARD_STEP_IN_PX;
        case "ArrowRight":
            return KEYBOARD_STEP_IN_PX;
        default:
            return null;
    }
}
