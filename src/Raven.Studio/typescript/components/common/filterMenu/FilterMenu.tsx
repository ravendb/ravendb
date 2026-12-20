import "./FilterMenu.scss";
import React, { ReactNode, useEffect, useRef, useState } from "react";
import classNames from "classnames";
import moment from "moment";
import Badge from "react-bootstrap/Badge";
import Button from "react-bootstrap/Button";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import Dropdown from "react-bootstrap/Dropdown";
import Form from "react-bootstrap/Form";
import { Icon } from "components/common/Icon";
import { Checkbox } from "components/common/Checkbox";
import { CustomDropdownToggle } from "components/common/Dropdown";
import DatePicker from "components/common/DatePicker";
import useUniqueId from "components/hooks/useUniqueId";
import IconName from "typings/server/icons";

export interface FilterOption<T> {
    value: T;
    label: string;
    count?: number;
}

interface FilterCategoryBase {
    key: string;
    label: string;
    icon: IconName;
}

export interface SearchFilterCategory extends FilterCategoryBase {
    type: "search";
    value: string;
    placeholder?: string;
    onChange(value: string): void;
}

export interface CheckboxListFilterCategory<T extends string = string> extends FilterCategoryBase {
    type: "checkboxList";
    options: FilterOption<T>[];
    selectedValues: T[];
    searchPlaceholder?: string;
    onChange(values: T[]): void;
}

export interface SingleChoiceFilterCategory<T = unknown> extends FilterCategoryBase {
    type: "singleChoice";
    options: FilterOption<T>[];
    selectedValue: T | null;
    defaultValue?: T;
    onChange(value: T | null): void;
}

export interface DateRange {
    start: Date | null;
    end: Date | null;
}

export interface DateRangeFilterCategory extends FilterCategoryBase {
    type: "dateRange";
    value: DateRange;
    onChange(value: DateRange): void;
}

export type FilterCategory =
    | SearchFilterCategory
    | CheckboxListFilterCategory
    | SingleChoiceFilterCategory
    | DateRangeFilterCategory;

const DATE_RANGE_LABEL_FORMAT = "L LT";
const TIME_INPUT_FORMAT = "HH:mm";
const MAX_OPTIONS_WITHOUT_SEARCH = 8;

export function isFilterCategoryActive(category: FilterCategory): boolean {
    switch (category.type) {
        case "search":
            return category.value.trim() !== "";
        case "checkboxList":
            return category.selectedValues.length > 0;
        case "singleChoice":
            return category.selectedValue != null && category.selectedValue !== category.defaultValue;
        case "dateRange":
            return category.value.start != null || category.value.end != null;
    }
}

function getFilterValueLabel(category: FilterCategory): string {
    switch (category.type) {
        case "search":
            return category.value;
        case "checkboxList":
            return category.options
                .filter((x) => category.selectedValues.includes(x.value))
                .map((x) => x.label)
                .join(", ");
        case "singleChoice":
            return category.options.find((x) => x.value === (category.selectedValue ?? category.defaultValue))?.label;
        case "dateRange":
            return [category.value.start, category.value.end]
                .map((x) => (x ? moment(x).format(DATE_RANGE_LABEL_FORMAT) : "..."))
                .join(" - ");
    }
}

function clearFilterCategory(category: FilterCategory) {
    switch (category.type) {
        case "search":
            return category.onChange("");
        case "checkboxList":
            return category.onChange([]);
        case "singleChoice":
            return category.onChange(null);
        case "dateRange":
            return category.onChange({ start: null, end: null });
    }
}

const filterMenuPopperConfig = { modifiers: [{ name: "offset", options: { offset: [0, 7] } }] };

interface FilterMenuProps {
    categories: FilterCategory[];
    title: string;
    label?: string;
    onToggle?: (isOpen: boolean) => void;
}

export function FilterMenu({ categories, title, label, onToggle }: FilterMenuProps) {
    const [isOpen, setIsOpen] = useState(false);
    const [openCategoryKey, setOpenCategoryKey] = useState<string>(null);
    const categoryItems = useRef(new Map<string, HTMLElement>());
    const categoryKeyToRefocus = useRef<string>(null);

    useEffect(() => {
        if (openCategoryKey == null && categoryKeyToRefocus.current) {
            categoryItems.current.get(categoryKeyToRefocus.current)?.focus();
            categoryKeyToRefocus.current = null;
        }
    }, [openCategoryKey]);

    const goBackToCategories = () => {
        categoryKeyToRefocus.current = openCategoryKey;
        setOpenCategoryKey(null);
    };

    const toggleMenu = (nextIsOpen: boolean) => {
        setIsOpen(nextIsOpen);
        onToggle?.(nextIsOpen);
        if (!nextIsOpen) {
            setOpenCategoryKey(null);
        }
    };

    const openCategory = categories.find((x) => x.key === openCategoryKey);
    const activeCategories = categories.filter(isFilterCategoryActive);
    const activeFiltersCount = activeCategories.length;

    return (
        <Dropdown as={ButtonGroup} show={isOpen} onToggle={toggleMenu} autoClose="outside" align="end">
            <Dropdown.Toggle
                as={CustomDropdownToggle}
                isCaretHidden
                title={title}
                aria-label={activeFiltersCount > 0 ? `${title} (${activeFiltersCount} active)` : title}
                className={classNames({ active: activeFiltersCount > 0 })}
            >
                <Icon icon="filter" margin={label ? undefined : "m-0"} />
                {label}
                {activeFiltersCount > 0 && (
                    <Badge pill bg="primary" className="filter-menu-count ms-1">
                        {activeFiltersCount}
                    </Badge>
                )}
            </Dropdown.Toggle>
            <Dropdown.Menu className="filter-menu-dropdown" popperConfig={filterMenuPopperConfig}>
                {openCategory ? (
                    <FilterCategoryMenu
                        category={openCategory}
                        isShown
                        onBack={goBackToCategories}
                        closeMenu={() => toggleMenu(false)}
                    />
                ) : (
                    <>
                        <MenuHeader
                            title="Filters"
                            actionLabel="Clear"
                            isActionVisible={activeFiltersCount > 0}
                            onAction={() => activeCategories.forEach(clearFilterCategory)}
                        />
                        {categories.map((category) => (
                            <Dropdown.Item
                                key={category.key}
                                ref={(element: HTMLButtonElement) => {
                                    categoryItems.current.set(category.key, element);
                                }}
                                as="button"
                                className="filter-menu-category-item"
                                onClick={() => setOpenCategoryKey(category.key)}
                            >
                                <Icon icon={category.icon} />
                                <span className="filter-menu-category-label">{category.label}</span>
                                {activeCategories.includes(category) && (
                                    <span className="filter-menu-active-dot">
                                        <span className="visually-hidden"> (active)</span>
                                    </span>
                                )}
                            </Dropdown.Item>
                        ))}
                    </>
                )}
            </Dropdown.Menu>
        </Dropdown>
    );
}

interface FilterChipsProps {
    categories: FilterCategory[];
    className?: string;
    children?: ReactNode;
    onToggle?: (isOpen: boolean) => void;
}

export function FilterChips({ categories, className, children, onToggle }: FilterChipsProps) {
    const [openChipKey, setOpenChipKey] = useState<string>(null);

    const toggleChip = (key: string, isOpen: boolean) => {
        setOpenChipKey(isOpen ? key : null);
        onToggle?.(isOpen);
    };

    const visibleCategories = categories.filter(
        (category) => category.key === openChipKey || isFilterCategoryActive(category)
    );

    if (visibleCategories.length === 0) {
        return null;
    }

    return (
        <div className={classNames("filter-chips", className)}>
            {visibleCategories.map((category) => (
                <FilterChip
                    key={category.key}
                    category={category}
                    isOpen={category.key === openChipKey}
                    setIsOpen={(isOpen) => toggleChip(category.key, isOpen)}
                />
            ))}
            {children}
        </div>
    );
}

interface FilterChipProps {
    category: FilterCategory;
    isOpen: boolean;
    setIsOpen: (isOpen: boolean) => void;
}

function FilterChip({ category, isOpen, setIsOpen }: FilterChipProps) {
    const clear = () => {
        setIsOpen(false);
        clearFilterCategory(category);
    };

    return (
        <Dropdown show={isOpen} onToggle={setIsOpen} autoClose="outside" className="filter-chip-dropdown">
            <div className="filter-chip">
                <Dropdown.Toggle
                    as="button"
                    type="button"
                    className="filter-chip-toggle"
                    title={`Change "${category.label}" filter`}
                >
                    <Icon icon={category.icon} />
                    <span className="filter-chip-label">{category.label}:</span>
                    <span
                        className={classNames("filter-chip-value", {
                            "filter-chip-value-full": category.type === "dateRange",
                        })}
                    >
                        {getFilterValueLabel(category)}
                    </span>
                </Dropdown.Toggle>
                <button
                    type="button"
                    className="filter-chip-clear"
                    title={`Clear "${category.label}" filter`}
                    onClick={clear}
                >
                    <Icon icon="close" margin="m-0" />
                </button>
            </div>
            <Dropdown.Menu className="filter-menu-dropdown" popperConfig={filterMenuPopperConfig}>
                <FilterCategoryMenu category={category} isShown={isOpen} closeMenu={() => setIsOpen(false)} />
            </Dropdown.Menu>
        </Dropdown>
    );
}

interface FilterCategoryMenuProps {
    category: FilterCategory;
    isShown: boolean;
    closeMenu: () => void;
    onBack?: () => void;
}

function FilterCategoryMenu({ category, isShown, closeMenu, onBack }: FilterCategoryMenuProps) {
    const optionsRef = useRef<HTMLDivElement>(null);

    useEffect(() => {
        if (isShown) {
            optionsRef.current?.querySelector<HTMLElement>("input, button")?.focus({ preventScroll: true });
        }
    }, [isShown]);

    const handleKeyDown = (e: React.KeyboardEvent) => {
        const target = e.target as HTMLElement;
        const isCheckbox = target instanceof HTMLInputElement && target.type === "checkbox";
        const isEmptySearch = target instanceof HTMLInputElement && target.type === "search" && !target.value;

        if (e.key === "Escape" && isEmptySearch) {
            closeMenu();
            return;
        }

        if ((e.key === "ArrowDown" || e.key === "ArrowUp") && isCheckbox) {
            e.preventDefault();
            const checkboxes = Array.from(
                optionsRef.current.querySelectorAll<HTMLInputElement>('input[type="checkbox"]')
            );
            const step = e.key === "ArrowDown" ? 1 : -1;
            checkboxes[checkboxes.indexOf(target) + step]?.focus();
        }
    };

    return (
        <>
            <div className="filter-menu-header justify-content-start">
                {onBack && (
                    <Button variant="link" className="p-0 me-1" onClick={onBack} title="Back to filters">
                        <Icon icon="arrow-thin-left" margin="m-0" />
                    </Button>
                )}
                <span>{category.label}</span>
            </div>
            <div ref={optionsRef} role="group" aria-label={category.label} onKeyDown={handleKeyDown}>
                <FilterCategoryControl category={category} closeMenu={closeMenu} />
            </div>
        </>
    );
}

function FilterCategoryControl({ category, closeMenu }: { category: FilterCategory; closeMenu: () => void }) {
    switch (category.type) {
        case "search":
            return <SearchFilter category={category} onEnter={closeMenu} />;
        case "checkboxList":
            return <CheckboxListFilter category={category} onEnter={closeMenu} />;
        case "singleChoice":
            return <SingleChoiceFilter category={category} onEnter={closeMenu} />;
        case "dateRange":
            return <DateRangeFilter category={category} />;
    }
}

function handleEnterKey(action: () => void) {
    return (e: React.KeyboardEvent) => {
        if (e.key === "Enter") {
            e.preventDefault();
            action();
        }
    };
}

function SearchField(props: React.ComponentProps<typeof Form.Control>) {
    return (
        <div className="filter-menu-field filter-menu-search">
            <Icon icon="search" margin="m-0" className="filter-menu-search-icon" />
            <Form.Control type="search" {...props} />
        </div>
    );
}

function SearchFilter({ category, onEnter }: { category: SearchFilterCategory; onEnter: () => void }) {
    return (
        <SearchField
            placeholder={category.placeholder}
            value={category.value}
            onChange={(e: React.ChangeEvent<HTMLInputElement>) => category.onChange(e.target.value)}
            onKeyDown={handleEnterKey(onEnter)}
        />
    );
}

function CheckboxListFilter({ category, onEnter }: { category: CheckboxListFilterCategory; onEnter: () => void }) {
    const { options, selectedValues, searchPlaceholder, onChange } = category;
    const [searchText, setSearchText] = useState("");
    const hasSearch = searchPlaceholder != null && options.length > MAX_OPTIONS_WITHOUT_SEARCH;
    const optionsListRef = useRef<HTMLDivElement>(null);

    const normalizedSearchText = searchText.trim().toLowerCase();
    const visibleOptions = options.filter((x) => x.label.toLowerCase().includes(normalizedSearchText));

    const toggleValue = (value: string) => {
        onChange(
            selectedValues.includes(value) ? selectedValues.filter((x) => x !== value) : [...selectedValues, value]
        );
    };

    const focusFirstOption = (e: React.KeyboardEvent) => {
        if (e.key === "ArrowDown") {
            e.preventDefault();
            optionsListRef.current?.querySelector<HTMLInputElement>('input[type="checkbox"]')?.focus();
        }
    };

    return (
        <>
            {hasSearch && (
                <SearchField
                    placeholder={searchPlaceholder}
                    aria-label={`Search ${category.label.toLowerCase()}`}
                    value={searchText}
                    onChange={(e: React.ChangeEvent<HTMLInputElement>) => setSearchText(e.target.value)}
                    onKeyDown={focusFirstOption}
                />
            )}
            <div ref={optionsListRef} className="filter-menu-checkbox-list">
                {visibleOptions.map((option) => (
                    <div key={option.value} className="filter-menu-checkbox">
                        <Checkbox
                            selected={selectedValues.includes(option.value)}
                            toggleSelection={() => toggleValue(option.value)}
                            onKeyDown={handleEnterKey(() => {
                                toggleValue(option.value);
                                onEnter();
                            })}
                        >
                            <FilterOptionLabel option={option} />
                        </Checkbox>
                    </div>
                ))}
                {visibleOptions.length === 0 && <div className="filter-menu-empty text-muted">No results</div>}
            </div>
        </>
    );
}

function SingleChoiceFilter({ category, onEnter }: { category: SingleChoiceFilterCategory; onEnter: () => void }) {
    const { options, selectedValue, defaultValue, onChange } = category;
    const shownValue = selectedValue ?? defaultValue;
    const pick = (value: unknown) => onChange(value === defaultValue ? null : value);
    const pickAndClose = (value: unknown) => {
        pick(value);
        onEnter();
    };

    return (
        <>
            {options.map((option) => {
                const isSelected = option.value === shownValue;
                return (
                    <Dropdown.Item
                        key={String(option.value)}
                        as="button"
                        type="button"
                        className="filter-menu-option"
                        aria-pressed={isSelected}
                        onClick={() => pick(option.value)}
                        onKeyDown={handleEnterKey(() => pickAndClose(option.value))}
                    >
                        <FilterOptionLabel option={option} />
                        {isSelected && <Icon icon="check" margin="ms-2" />}
                    </Dropdown.Item>
                );
            })}
        </>
    );
}

interface TimeFieldProps {
    id: string;
    label: string;
    value: string;
    onChange: (time: string) => void;
}

function TimeField({ id, label, value, onChange }: TimeFieldProps) {
    return (
        <Form.Group className="flex-fill" controlId={id}>
            <Form.Label className="small mb-1">{label}</Form.Label>
            <DatePicker
                selected={withTime(new Date(), value)}
                onChange={(date: Date | null) => date && onChange(moment(date).format(TIME_INPUT_FORMAT))}
                showTimeSelect
                showTimeSelectOnly
                timeCaption={label}
                dateFormat={TIME_INPUT_FORMAT}
                portalId={null}
            />
        </Form.Group>
    );
}

function withTime(date: Date, time: string) {
    const parsedTime = moment(time, TIME_INPUT_FORMAT);
    return moment(date).hours(parsedTime.hours()).minutes(parsedTime.minutes()).toDate();
}

function DateRangeFilter({ category }: { category: DateRangeFilterCategory }) {
    const { value, onChange } = category;
    const idPrefix = useUniqueId("filter-menu-date-range-");
    const [startTimeBeforeDate, setStartTimeBeforeDate] = useState("00:00");
    const [endTimeBeforeDate, setEndTimeBeforeDate] = useState("23:59");
    const startTime = value.start ? moment(value.start).format(TIME_INPUT_FORMAT) : startTimeBeforeDate;
    const endTime = value.end ? moment(value.end).format(TIME_INPUT_FORMAT) : endTimeBeforeDate;

    const toRange = (startDate: Date | null, endDate: Date | null, start = startTime, end = endTime): DateRange => ({
        start: startDate && moment(withTime(startDate, start)).startOf("minute").toDate(),
        end: endDate && moment(withTime(endDate, end)).endOf("minute").toDate(),
    });

    return (
        <div className="filter-menu-field filter-menu-date-range">
            <DatePicker
                inline
                selectsRange
                startDate={value.start}
                endDate={value.end}
                onChange={([startDate, endDate]) => onChange(toRange(startDate, endDate))}
            />
            <div className="hstack gap-2">
                <TimeField
                    id={`${idPrefix}-start-time`}
                    label="Start time"
                    value={startTime}
                    onChange={(time) => {
                        setStartTimeBeforeDate(time);
                        onChange(toRange(value.start, value.end, time, endTime));
                    }}
                />
                <TimeField
                    id={`${idPrefix}-end-time`}
                    label="End time"
                    value={endTime}
                    onChange={(time) => {
                        setEndTimeBeforeDate(time);
                        onChange(toRange(value.start, value.end, startTime, time));
                    }}
                />
            </div>
        </div>
    );
}

function FilterOptionLabel({ option }: { option: FilterOption<unknown> }) {
    return (
        <>
            <span className="filter-menu-option-label">{option.label}</span>
            {option.count != null && <span className="filter-menu-option-count"> {option.count.toLocaleString()}</span>}
        </>
    );
}

interface MenuHeaderProps {
    title: string;
    actionLabel: string;
    isActionVisible: boolean;
    onAction: () => void;
}

export function MenuHeader({ title, actionLabel, isActionVisible, onAction }: MenuHeaderProps) {
    const headerRef = useRef<HTMLDivElement>(null);

    const runActionKeepingFocusInMenu = () => {
        onAction();
        const header = headerRef.current;
        Array.from(header.parentElement.querySelectorAll<HTMLElement>("input, button"))
            .find((x) => !header.contains(x))
            ?.focus();
    };

    return (
        <div ref={headerRef} className="filter-menu-header">
            <span>{title}</span>
            <Button
                variant="link"
                size="xs"
                className={classNames("p-0", { invisible: !isActionVisible })}
                onClick={runActionKeepingFocusInMenu}
                disabled={!isActionVisible}
            >
                <Icon icon="reset" />
                {actionLabel}
            </Button>
        </div>
    );
}
