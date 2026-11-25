import { Meta, StoryObj } from "@storybook/react-webpack5";
import { useState } from "react";
import ButtonGroup from "react-bootstrap/ButtonGroup";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import {
    CheckboxListFilterCategory,
    FilterCategory,
    FilterChips,
    FilterMenu,
    SingleChoiceFilterCategory,
} from "./FilterMenu";

export default {
    title: "Bits/FilterMenu",
    decorators: [withStorybookContexts, withBootstrap5],
} satisfies Meta;

type Region = "Europe" | "America" | "Asia";

interface Server {
    name: string;
    region: Region;
    isOnline: boolean;
    lastSeenInDays: number;
}

const servers: Server[] = [
    { name: "orders-eu-1", region: "Europe", isOnline: true, lastSeenInDays: 0 },
    { name: "orders-eu-2", region: "Europe", isOnline: false, lastSeenInDays: 12 },
    { name: "billing-us-1", region: "America", isOnline: true, lastSeenInDays: 0 },
    { name: "billing-us-2", region: "America", isOnline: true, lastSeenInDays: 0 },
    { name: "search-asia-1", region: "Asia", isOnline: false, lastSeenInDays: 3 },
    { name: "search-asia-2", region: "Asia", isOnline: true, lastSeenInDays: 0 },
];

const regionOptions: { value: Region; label: string }[] = [
    { value: "Europe", label: "Europe" },
    { value: "America", label: "America" },
    { value: "Asia", label: "Asia" },
];

const DEFAULT_LAST_SEEN_IN_DAYS = 30;

function FilterMenuStory({ label }: { label?: string }) {
    const [name, setName] = useState("");
    const [regions, setRegions] = useState<Region[]>([]);
    const [isOnline, setIsOnline] = useState<boolean>(null);
    const [lastSeenInDays, setLastSeenInDays] = useState<number>(null);

    const matchesName = (server: Server) => server.name.includes(name.trim());
    const matchesRegion = (server: Server) => regions.length === 0 || regions.includes(server.region);
    const matchesOnline = (server: Server) => isOnline == null || server.isOnline === isOnline;
    const matchesLastSeen = (server: Server) => server.lastSeenInDays <= (lastSeenInDays ?? DEFAULT_LAST_SEEN_IN_DAYS);

    const categories: FilterCategory[] = [
        {
            key: "name",
            label: "Server name",
            icon: "server",
            type: "text",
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
                count: servers.filter((x) => x.region === option.value && matchesName(x) && matchesOnline(x)).length,
            })),
            selectedValues: regions,
            onChange: (values) => setRegions(values),
        } satisfies CheckboxListFilterCategory<Region>,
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
            icon: "clock",
            type: "singleChoice",
            options: [
                { value: 1, label: "1 day" },
                { value: 7, label: "7 days" },
                { value: DEFAULT_LAST_SEEN_IN_DAYS, label: "30 days" },
            ],
            selectedValue: lastSeenInDays,
            defaultValue: DEFAULT_LAST_SEEN_IN_DAYS,
            onChange: setLastSeenInDays,
        } satisfies SingleChoiceFilterCategory<number>,
    ];

    const visibleServers = servers.filter(
        (x) => matchesName(x) && matchesRegion(x) && matchesOnline(x) && matchesLastSeen(x)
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

export const Default: StoryObj = {
    render: () => <FilterMenuStory />,
};

export const WithLabel: StoryObj = {
    render: () => <FilterMenuStory label="Filter" />,
};
