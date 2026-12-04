import { Meta, StoryObj } from "@storybook/react-webpack5";
import { fn } from "storybook/test";
import moment from "moment";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import { RichPanel } from "components/common/RichPanel";
import {
    Timeline,
    TimelineCell,
    TimelineGroup,
    TimelineItemColor,
    TimelineLegendItem,
    TimelineOverlap,
} from "./Timeline";
import { formatTimelineRange, TimeRange } from "./timelineUtils";

const NOW = moment("2026-11-24T12:30:00").toDate();

const RANGE_START = moment(NOW).startOf("hour").subtract(23, "hours");

const STEP_IN_HOURS = 1;

interface TimelineStoryArgs {
    hasOverlaps: boolean;
    hasLongValues: boolean;
    width: number;
    onRangeSelect?: (range: TimeRange) => void;
}

export default {
    title: "Bits/Timeline",
    decorators: [withStorybookContexts, withBootstrap5],
    render: (args) => (
        <RichPanel className="p-3" style={{ maxWidth: args.width }}>
            <Timeline
                groups={getGroups(args)}
                range={{ start: RANGE_START.toDate(), end: RANGE_START.clone().add(24, "hours").toDate() }}
                legend={LEGEND}
                renderCellDetails={(cell) => <div className="fw-semibold">{cell.label}</div>}
                onRangeSelect={args.onRangeSelect}
            />
        </RichPanel>
    ),
    args: {
        hasOverlaps: true,
        hasLongValues: false,
        width: 1580,
    },
} satisfies Meta<TimelineStoryArgs>;

type Story = StoryObj<TimelineStoryArgs>;

export const Default: Story = {};

export const WithoutOverlaps: Story = {
    args: { hasOverlaps: false },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const Narrow: Story = {
    args: { width: 700 },
};

export const ZoomBySelection: Story = {
    args: { onRangeSelect: fn() },
};

const LEGEND: TimelineLegendItem[] = [
    { label: "Completed", color: "success" },
    { label: "Failed", color: "danger" },
    { label: "Skipped", color: "secondary" },
    { label: "Canceled", color: "orange" },
    { label: "Snapshot", isHatched: true },
    { label: "Multiple runs", isGrouped: true },
];

const HOURLY_COLORS: TimelineItemColor[] = ["success", "success", "success", "danger", "success", "secondary"];

function getGroups({ hasOverlaps, hasLongValues }: TimelineStoryArgs): TimelineGroup[] {
    const taskName = hasLongValues ? "Daily backup of all orders and customers to Azure" : "Daily backup";

    return ["A", "B"].map((nodeTag) => ({
        id: nodeTag,
        title: hasLongValues ? `Node ${nodeTag} with a very long name` : `Node ${nodeTag}`,
        icon: "node",
        iconColor: "node",
        rows: [
            {
                id: "daily",
                title: taskName,
                subtitle: "Backup",
                cells: Array.from({ length: 24 }, (_, hour) =>
                    cell(`${nodeTag}-daily-${hour}`, hour, HOURLY_COLORS[hour % HOURLY_COLORS.length], taskName, {
                        isGrouped: hour % 5 === 0,
                    })
                ),
            },
            {
                id: "weekly",
                title: "Weekly snapshot",
                subtitle: "Snapshot",
                cells: [
                    cell(`${nodeTag}-weekly-1`, 2, "success", "Weekly snapshot", { isHatched: true }),
                    cell(`${nodeTag}-weekly-2`, 3, "danger", "Weekly snapshot", { isHatched: true, isGrouped: true }),
                    cell(`${nodeTag}-weekly-3`, 14, "orange", "Weekly snapshot", { isHatched: true }),
                ],
            },
        ],
        overlaps: hasOverlaps ? [overlap(`${nodeTag}-overlap-1`, 2, [taskName, "Weekly snapshot"])] : [],
    }));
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
    return { id, ...getHourRange(hour), durationInMs: 25 * 60_000, names };
}
