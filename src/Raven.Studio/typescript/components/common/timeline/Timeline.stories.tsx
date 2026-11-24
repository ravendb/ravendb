import { Meta, StoryObj } from "@storybook/react-webpack5";
import moment from "moment";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import { RichPanel } from "components/common/RichPanel";
import { Timeline, TimelineGroup, TimelineItem, TimelineItemColor, TimelineLegendItem } from "./Timeline";

const NOW = moment("2026-11-24T12:30:00").toDate();

interface TimelineStoryArgs {
    hasOverlaps: boolean;
    hasLongValues: boolean;
    width: number;
}

export default {
    title: "Bits/Timeline",
    decorators: [withStorybookContexts, withBootstrap5],
    render: (args) => (
        <RichPanel className="p-3" style={{ maxWidth: args.width }}>
            <Timeline
                groups={getGroups(args)}
                range={{ start: moment(NOW).subtract(24, "hours").toDate(), end: NOW }}
                now={NOW}
                legend={LEGEND}
                renderItemDetails={(item) => (
                    <>
                        <div className="fw-semibold">{item.label}</div>
                        <div>{moment(item.start).format("MMM D, HH:mm:ss")}</div>
                    </>
                )}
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

const LEGEND: TimelineLegendItem[] = [
    { label: "Completed", color: "success" },
    { label: "Failed", color: "danger" },
    { label: "Skipped", color: "secondary" },
    { label: "Canceled", color: "orange" },
    { label: "Snapshot", isHatched: true },
];

function getGroups({ hasOverlaps, hasLongValues }: TimelineStoryArgs): TimelineGroup[] {
    const taskName = hasLongValues ? "Daily backup of all orders and customers to Azure" : "Daily backup";

    return ["A", "B"].map((nodeTag) => ({
        id: nodeTag,
        title: hasLongValues ? `Node ${nodeTag} with a very long name` : `Node ${nodeTag}`,
        icon: "node",
        rows: [
            {
                id: "daily",
                title: taskName,
                subtitle: "Backup",
                items: [
                    item(`${nodeTag}-daily-full`, 23, 120, "success", taskName),
                    ...hourlyItems(`${nodeTag}-daily`, 20, taskName),
                    item(`${nodeTag}-daily-latest`, 0.01, 1 / 60, "success", taskName),
                ],
            },
            {
                id: "weekly",
                title: "Weekly snapshot",
                subtitle: "Snapshot",
                items: [
                    item(`${nodeTag}-weekly-1`, hasOverlaps ? 21.2 : 15.5, 4, "success", "Weekly snapshot", true),
                    item(`${nodeTag}-weekly-2`, hasOverlaps ? 22.5 : 18.6, 30, "danger", "Weekly snapshot", true),
                    item(`${nodeTag}-weekly-3`, 9.05, 1 / 60, "orange", "Weekly snapshot", true),
                ],
            },
        ],
    }));
}

function hourlyItems(idPrefix: string, count: number, label: string): TimelineItem[] {
    const colors: TimelineItemColor[] = ["success", "success", "success", "danger", "success", "secondary"];

    return Array.from({ length: count }, (_, i) =>
        item(`${idPrefix}-${i}`, 20 - i, 1 / 60, colors[i % colors.length], label)
    );
}

function item(
    id: string,
    hoursAgo: number,
    durationInMinutes: number,
    color: TimelineItemColor,
    label: string,
    isHatched = false
): TimelineItem {
    const start = moment(NOW).subtract(hoursAgo, "hours");
    const end = start.clone().add(durationInMinutes, "minutes");

    return {
        id,
        start: start.toDate(),
        end: end.toDate(),
        color,
        isHatched,
        label: `${label}, ${start.format("HH:mm")}`,
    };
}
