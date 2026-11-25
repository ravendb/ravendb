import { Meta, StoryObj } from "@storybook/react-webpack5";
import { useState } from "react";
import moment from "moment";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import {
    CheckboxListFilterCategory,
    DateRange,
    FilterCategory,
    FilterChips,
    FilterMenu,
    SingleChoiceFilterCategory,
} from "./FilterMenu";

export default {
    title: "Bits/FilterMenu",
    decorators: [withStorybookContexts, withBootstrap5],
    render: (args) => <FilterMenuStory {...args} />,
} satisfies Meta<FilterMenuStoryArgs>;

type Region = "Europe" | "America" | "Asia";

interface Server {
    name: string;
    region: Region;
    isOnline: boolean;
    lastSeen: Date;
}

const daysAgo = (days: number) => moment().subtract(days, "days").toDate();

const servers: Server[] = [
    { name: "orders-eu-1", region: "Europe", isOnline: true, lastSeen: daysAgo(0) },
    { name: "orders-eu-2", region: "Europe", isOnline: false, lastSeen: daysAgo(3) },
    { name: "billing-us-1", region: "America", isOnline: true, lastSeen: daysAgo(1) },
    { name: "billing-us-2", region: "America", isOnline: true, lastSeen: daysAgo(7) },
    { name: "search-asia-1", region: "Asia", isOnline: false, lastSeen: daysAgo(14) },
    { name: "search-asia-2", region: "Asia", isOnline: true, lastSeen: daysAgo(2) },
    { name: "reports-eu-1", region: "Europe", isOnline: true, lastSeen: daysAgo(5) },
    { name: "reports-us-1", region: "America", isOnline: false, lastSeen: daysAgo(9) },
    { name: "reports-asia-1", region: "Asia", isOnline: true, lastSeen: daysAgo(4) },
];

const regionOptions: { value: Region; label: string }[] = [
    { value: "Europe", label: "Europe" },
    { value: "America", label: "America" },
    { value: "Asia", label: "Asia" },
];

const DEFAULT_SEEN_WITHIN_IN_DAYS = 30;

interface FilterMenuStoryArgs {
    label?: string;
}

function FilterMenuStory({ label }: FilterMenuStoryArgs) {
    const [name, setName] = useState("");
    const [regions, setRegions] = useState<Region[]>([]);
    const [serverNames, setServerNames] = useState<string[]>([]);
    const [isOnline, setIsOnline] = useState<boolean>(null);
    const [lastSeen, setLastSeen] = useState<DateRange>({ start: null, end: null });
    const [seenWithinInDays, setSeenWithinInDays] = useState<number>(null);

    const matchesName = (server: Server) => server.name.includes(name.trim());
    const matchesRegion = (server: Server) => regions.length === 0 || regions.includes(server.region);
    const matchesServerName = (server: Server) => serverNames.length === 0 || serverNames.includes(server.name);
    const matchesOnline = (server: Server) => isOnline == null || server.isOnline === isOnline;
    const matchesLastSeen = (server: Server) =>
        (lastSeen.start == null || server.lastSeen >= lastSeen.start) &&
        (lastSeen.end == null || server.lastSeen <= lastSeen.end);
    const matchesSeenWithin = (server: Server) =>
        moment().diff(server.lastSeen, "days") <= (seenWithinInDays ?? DEFAULT_SEEN_WITHIN_IN_DAYS);

    const categories: FilterCategory[] = [
        {
            key: "name",
            label: "Server name",
            icon: "server",
            type: "search",
            value: name,
            placeholder: "e.g. orders",
            onChange: setName,
        },
        {
            key: "region",
            label: "Region",
            icon: "global",
            type: "checkboxList",
            options: regionOptions.map((option) => ({
                ...option,
                count: servers.filter(
                    (x) =>
                        x.region === option.value &&
                        matchesName(x) &&
                        matchesServerName(x) &&
                        matchesOnline(x) &&
                        matchesLastSeen(x) &&
                        matchesSeenWithin(x)
                ).length,
            })),
            selectedValues: regions,
            onChange: (values) => setRegions(values),
        } satisfies CheckboxListFilterCategory<Region>,
        {
            key: "servers",
            label: "Servers",
            icon: "cluster",
            type: "checkboxList",
            options: servers.map((x) => ({ value: x.name, label: x.name })),
            selectedValues: serverNames,
            searchPlaceholder: "e.g. orders-eu-1",
            onChange: setServerNames,
        },
        {
            key: "online",
            label: "Online",
            icon: "connected",
            type: "singleChoice",
            options: [
                { value: true, label: "Yes" },
                { value: false, label: "No" },
            ],
            selectedValue: isOnline,
            onChange: setIsOnline,
        } satisfies SingleChoiceFilterCategory<boolean>,
        {
            key: "lastSeen",
            label: "Last seen",
            icon: "calendar",
            type: "dateRange",
            value: lastSeen,
            onChange: setLastSeen,
        },
        {
            key: "seenWithin",
            label: "Seen within",
            icon: "clock",
            type: "singleChoice",
            options: [
                { value: 1, label: "1 day" },
                { value: 7, label: "7 days" },
                { value: DEFAULT_SEEN_WITHIN_IN_DAYS, label: "30 days" },
            ],
            selectedValue: seenWithinInDays,
            defaultValue: DEFAULT_SEEN_WITHIN_IN_DAYS,
            onChange: setSeenWithinInDays,
        } satisfies SingleChoiceFilterCategory<number>,
    ];

    const visibleServers = servers.filter(
        (x) =>
            matchesName(x) &&
            matchesRegion(x) &&
            matchesServerName(x) &&
            matchesOnline(x) &&
            matchesLastSeen(x) &&
            matchesSeenWithin(x)
    );

    return (
        <div className="vstack gap-2" style={{ maxWidth: 600 }}>
            <div className="d-flex justify-content-between align-items-center">
                <h4 className="mb-0">Servers</h4>
                <ButtonGroup size="sm">
                    <FilterMenu categories={categories} title="Filter servers" label={label} />
                </ButtonGroup>
            </div>
            <FilterChips categories={categories}>
                <span className="text-muted ms-1">
                    {visibleServers.length} of {servers.length} servers
                </span>
            </FilterChips>
            <ul className="mb-0">
                {visibleServers.map((x) => (
                    <li key={x.name}>
                        {x.name} ({x.region}, {x.isOnline ? "online" : "offline"})
                    </li>
                ))}
            </ul>
        </div>
    );
}

export const Default: StoryObj<FilterMenuStoryArgs> = {};

export const WithLabel: StoryObj<FilterMenuStoryArgs> = {
    args: { label: "Filter" },
};
