import React, { ReactNode, useEffect } from "react";
import classNames from "classnames";
import { Icon } from "../Icon";
import IconName from "typings/server/icons";
import useUniqueId from "components/hooks/useUniqueId";
import "./Toggles.scss";

export interface RadioToggleWithIconInputItem<T extends string | number | boolean = string> {
    label?: string | ReactNode | ReactNode[];
    value: T;
    iconName: IconName;
    title?: string;
}

export interface RadioToggleWithIconProps<T extends string | number | boolean = string> {
    name: string;
    leftItem: RadioToggleWithIconInputItem<T>;
    rightItem: RadioToggleWithIconInputItem<T>;
    selectedValue: T;
    setSelectedValue: (x: T) => void;
    className?: string;
    disabled?: boolean;
}

export function RadioToggleWithIcon<T extends string | number | boolean = string>({
    name,
    leftItem,
    rightItem,
    selectedValue,
    setSelectedValue,
    className,
    disabled,
}: RadioToggleWithIconProps<T>) {
    const uniqueId = useUniqueId("radio-toggle");
    const leftId = `${uniqueId}-left`;
    const rightId = `${uniqueId}-right`;
    const isIconOnly = leftItem.label == null && rightItem.label == null;

    useEffect(() => {
        if (selectedValue == null) {
            setSelectedValue(leftItem.value);
        }
    }, [leftItem.value, selectedValue, setSelectedValue]);

    return (
        <div className={classNames("radio-toggle", { "radio-toggle-icon-only": isIconOnly }, className)}>
            <input
                type="radio"
                id={leftId}
                name={name}
                title={leftItem.title}
                checked={selectedValue === leftItem.value}
                onChange={() => setSelectedValue(leftItem.value)}
                disabled={disabled}
            />
            {leftItem.label != null && <label htmlFor={leftId}>{leftItem.label}</label>}

            <input
                type="radio"
                id={rightId}
                name={name}
                title={rightItem.title}
                checked={selectedValue === rightItem.value}
                onChange={() => setSelectedValue(rightItem.value)}
                disabled={disabled}
            />
            {rightItem.label != null && <label htmlFor={rightId}>{rightItem.label}</label>}

            <div className="toggle-knob">
                <Icon icon={leftItem.iconName} margin="m-0" />
                <Icon icon={rightItem.iconName} margin="m-0" />
            </div>
        </div>
    );
}
