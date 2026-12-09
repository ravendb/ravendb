import { useMemo } from "react";
import { Meta, StoryObj } from "@storybook/react-webpack5";
import { fn, userEvent } from "storybook/test";
import moment from "moment";
import { TimeInMs } from "common/constants/timeInMs";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import {
    Timeline,
    TimelineCell,
    TimelineGroup,
    TimelineItemColor,
    TimelineLegendItem,
    TimelineOverlap,
    TimelineSection,
    TimelineSubgroup,
} from "./Timeline";
import { TimelineBreadcrumb, TimelineNavigation, TimelinePanel } from "./TimelinePanel";
import { formatTimelineRange, getLaterHalf, TimeRange } from "./timelineUtils";
import { useTimelineCollapse } from "./useTimelineCollapse";
import { useTimelineZoom } from "./useTimelineZoom";

const NOW = moment("2026-11-24T12:30:00").toDate();

const RANGE_START = moment(NOW).startOf("hour").subtract(23, "hours");

const FULL_RANGE: TimeRange = { start: RANGE_START.toDate(), end: RANGE_START.clone().add(24, "hours").toDate() };

const STEP_IN_HOURS = 1;

const MIN_ZOOMED_RANGE_IN_MS = TimeInMs.Hour;

interface TimelineStoryArgs {
    subgroupsCount: number;
    hasOverlaps: boolean;
    hasLongValues: boolean;
    width: number;
    height: number;
    onRangeSelect?: (range: TimeRange) => void;
}

export default {
    title: "Bits/Timeline",
    decorators: [withStorybookContexts, withBootstrap5],
    render: (args) => <TimelineStory {...args} />,
    args: {
        subgroupsCount: 2,
        hasOverlaps: true,
        hasLongValues: false,
        width: 1580,
        height: 900,
    },
} satisfies Meta<TimelineStoryArgs>;

type Story = StoryObj<TimelineStoryArgs>;

export const Default: Story = {};

export const WithoutSubgroups: Story = {
    args: { subgroupsCount: 0 },
};

export const WithoutOverlaps: Story = {
    args: { hasOverlaps: false },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const WideNames: Story = {
    args: { hasLongValues: true },
    play: async ({ canvas }) => {
        (await canvas.findByRole("separator", { name: "Width of the names" })).focus();
        await userEvent.keyboard("{ArrowRight>10/}");
    },
};

export const Narrow: Story = {
    args: { width: 700 },
};

export const ManySubgroups: Story = {
    args: { subgroupsCount: 12, height: 500 },
};

export const ZoomBySelection: Story = {
    args: { onRangeSelect: fn() },
};

export const ZoomedIn: Story = {
    play: async ({ canvas }) => {
        await userEvent.click(await canvas.findByRole("button", { name: "Zoom in" }));
    },
};

function TimelineStory(args: TimelineStoryArgs) {
    const zoom = useTimelineZoom(FULL_RANGE, null);
    const groups = useMemo(() => getGroups(args), [args]);
    const collapse = useTimelineCollapse(groups);
    const canZoomIn = zoom.range.end.getTime() - zoom.range.start.getTime() > MIN_ZOOMED_RANGE_IN_MS;

    return (
        <div className="vstack" style={{ maxWidth: args.width, maxHeight: args.height }}>
            <TimelinePanel
                header={
                    <>
                        <TimelineBreadcrumb
                            fullRangeLabel="Last 24 hours"
                            zoomedRangeLabel={zoom.isZoomed ? formatTimelineRange(zoom.range) : null}
                            onReset={zoom.reset}
                        />
                        <TimelineNavigation
                            zoom={zoom}
                            collapse={collapse}
                            canZoomIn={canZoomIn}
                            onZoomIn={() => zoom.zoomIn(getLaterHalf(zoom.range))}
                        />
                    </>
                }
            >
                <Timeline
                    groups={groups}
                    range={zoom.range}
                    legend={LEGEND}
                    collapse={collapse}
                    renderCellDetails={(cell) => <div className="fw-semibold">{cell.label}</div>}
                    onRangeSelect={
                        args.onRangeSelect &&
                        ((range) => {
                            args.onRangeSelect(range);
                            zoom.zoomIn(range);
                        })
                    }
                />
            </TimelinePanel>
        </div>
    );
}

const LEGEND: TimelineLegendItem[] = [
    { label: "Completed", color: "success" },
    { label: "Failed", color: "danger" },
    { label: "Skipped", color: "secondary" },
    { label: "Canceled", color: "orange" },
    { label: "Snapshot", isHatched: true },
    { label: "Multiple runs", isGrouped: true },
];

const HOURLY_COLORS: TimelineItemColor[] = ["success", "success", "success", "danger", "success", "secondary"];

const DATABASE_NAMES = ["Orders", "Invoices", "Customers", "Products", "Shipments", "Suppliers"];

function getGroups({ subgroupsCount, hasOverlaps, hasLongValues }: TimelineStoryArgs): TimelineGroup[] {
    return ["A", "B"].map((nodeTag) => {
        const overlaps = hasOverlaps ? [overlap(`${nodeTag}-overlap-1`, 2, ["Daily backup", "Weekly snapshot"])] : [];

        return {
            id: nodeTag,
            title: hasLongValues ? `Node ${nodeTag} with a very long name` : `Node ${nodeTag}`,
            icon: "node",
            iconColor: "node",
            overlaps,
            sections: subgroupsCount === 0 ? getSections(nodeTag, hasLongValues) : [],
            subgroups: Array.from({ length: subgroupsCount }, (_, index) =>
                getSubgroup(nodeTag, index, overlaps, hasLongValues)
            ),
        };
    });
}

function getSubgroup(
    nodeTag: string,
    index: number,
    overlaps: TimelineOverlap[],
    hasLongValues: boolean
): TimelineSubgroup {
    const databaseName = DATABASE_NAMES[index % DATABASE_NAMES.length];
    const suffix = index < DATABASE_NAMES.length ? "" : ` ${Math.floor(index / DATABASE_NAMES.length) + 1}`;
    const title = hasLongValues && index === 0 ? `${databaseName} archive of the West Europe region` : databaseName;
    const sections = getSections(`${nodeTag}-${index}`, hasLongValues);

    return {
        id: `${databaseName}${suffix}`,
        title: `${title}${suffix}`,
        note: index === 1 ? "shard #0" : undefined,
        overlaps,
        sections,
    };
}

function getSections(idPrefix: string, hasLongValues: boolean): TimelineSection[] {
    const taskName = hasLongValues ? "Daily backup of all orders and customers to Azure" : "Daily backup";

    return [
        {
            id: "database",
            rows: [
                {
                    id: "daily",
                    title: taskName,
                    cells: Array.from({ length: 24 }, (_, hour) =>
                        cell(`${idPrefix}-daily-${hour}`, hour, HOURLY_COLORS[hour % HOURLY_COLORS.length], taskName, {
                            isGrouped: hour % 5 === 0,
                        })
                    ),
                },
                {
                    id: "weekly",
                    title: "Weekly snapshot",
                    hint: "Weekly snapshot\nSnapshot, deleted task",
                    isMuted: true,
                    cells: [
                        cell(`${idPrefix}-weekly-1`, 2, "success", "Weekly snapshot", { isHatched: true }),
                        cell(`${idPrefix}-weekly-2`, 3, "danger", "Weekly snapshot", {
                            isHatched: true,
                            isGrouped: true,
                        }),
                        cell(`${idPrefix}-weekly-3`, 14, "orange", "Weekly snapshot", { isHatched: true }),
                    ],
                },
            ],
        },
        {
            id: "server-wide",
            title: "Server-wide backups",
            rows: [
                {
                    id: "nightly",
                    title: "Nightly backup",
                    cells: [
                        cell(`${idPrefix}-nightly-1`, 1, "success", "Nightly backup"),
                        cell(`${idPrefix}-nightly-2`, 13, "success", "Nightly backup"),
                    ],
                },
            ],
        },
    ];
}

function getHourRange(hour: number) {
    const start = RANGE_START.clone().add(hour * STEP_IN_HOURS, "hours");
    return { start: start.toDate(), end: start.clone().add(STEP_IN_HOURS, "hours").toDate() };
}

function cell(
    id: string,
    hour: number,
    color: TimelineItemColor,
    label: string,
    marks: Pick<TimelineCell, "isHatched" | "isGrouped"> = {}
): TimelineCell {
    const range = getHourRange(hour);

    return { id, ...range, color, ...marks, label: `${label}, ${formatTimelineRange(range)}` };
}

function overlap(id: string, hour: number, names: string[]): TimelineOverlap {
    return { id, ...getHourRange(hour), durationInMs: 25 * TimeInMs.Minute, names };
}
