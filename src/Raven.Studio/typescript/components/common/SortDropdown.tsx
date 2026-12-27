import React, { ReactNode } from "react";
import "./SortDropdown.scss";
import { Icon } from "./Icon";
import { Radio } from "./Checkbox";
import IconName from "typings/server/icons";
import Dropdown from "react-bootstrap/Dropdown";
import classNames from "classnames";
import { CustomDropdownToggle } from "components/common/Dropdown";

interface SortDropdownProps {
    label: ReactNode | ReactNode[];
    children: ReactNode | ReactNode[];
    className?: string;
}

export function SortDropdown(props: SortDropdownProps) {
    const { label, children, className } = props;
    return (
        <Dropdown className={classNames("sort-dropdown", className)}>
            <Dropdown.Toggle
                as={CustomDropdownToggle}
                variant="secondary"
                className="sort-dropdown-toggle d-flex align-items-center"
                isCaretHidden
            >
                <div className="flex-grow d-flex align-items-center">{label}</div>
            </Dropdown.Toggle>
            <Dropdown.Menu className="py-4 px-5">
                <div className="hstack gap-5">{children}</div>
            </Dropdown.Menu>
        </Dropdown>
    );
}

type SortableValue = string | number | boolean;

export interface sortItem<T extends SortableValue = string> {
    label: string;
    value: T;
    icon?: IconName;
}

interface SortDropdownRadioListProps<T extends SortableValue = string> {
    radioOptions: sortItem<T>[];
    label?: string;
    selected: T;
    setSelected: (value: T) => void;
}

export function SortDropdownRadioList<T extends SortableValue = string>(props: SortDropdownRadioListProps<T>) {
    const { radioOptions, label, selected, setSelected } = props;

    return (
        <div className="vstack gap-1 dropdown-radio-group">
            {label && <div className="small-label mb-2">{label}</div>}
            {radioOptions.map((item) => (
                <Radio
                    key={item.value.toString()}
                    selected={item.value === selected}
                    toggleSelection={() => setSelected(item.value)}
                >
                    {item.icon && <Icon icon={item.icon} />}
                    {item.label}
                </Radio>
            ))}
        </div>
    );
}
