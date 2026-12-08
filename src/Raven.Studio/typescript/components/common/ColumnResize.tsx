import { HTMLAttributes, MouseEvent } from "react";

type SeparatorProps = Pick<
    HTMLAttributes<HTMLDivElement>,
    | "className"
    | "title"
    | "onKeyDown"
    | "onDoubleClick"
    | "aria-label"
    | "aria-valuenow"
    | "aria-valuemin"
    | "aria-valuemax"
>;

interface ColumnResizeProps extends SeparatorProps {
    handleMouseDown: (e: MouseEvent) => void;
    placement?: "left" | "right";
}

export default function ColumnResize({ handleMouseDown, placement = "left", ...separatorProps }: ColumnResizeProps) {
    const isFocusable = separatorProps.onKeyDown != null;

    return (
        <div
            role={isFocusable ? "separator" : undefined}
            aria-orientation={isFocusable ? "vertical" : undefined}
            tabIndex={isFocusable ? 0 : undefined}
            style={{
                position: "absolute",
                left: placement === "left" ? "-5px" : undefined,
                right: placement === "right" ? "-5px" : undefined,
                top: 0,
                bottom: 0,
                width: "10px",
                cursor: "col-resize",
            }}
            onMouseDown={handleMouseDown}
            {...separatorProps}
        />
    );
}
