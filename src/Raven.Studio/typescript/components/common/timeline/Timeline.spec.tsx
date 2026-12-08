import { composeStories } from "@storybook/react-webpack5";
import moment from "moment";
import { rtlRender, within } from "test/rtlTestUtils";
import * as stories from "./Timeline.stories";

const { Default, ManySubgroups, ZoomBySelection } = composeStories(stories);

const PLOT_LEFT_IN_PX = 100;
const PLOT_WIDTH_IN_PX = 400;

describe("Timeline", () => {
    it("moves between the cells of a row with the arrow keys and leaves one tab stop in the row", async () => {
        const { screen, user } = rtlRender(<Default />);

        const row = within(screen.getAllByRole("toolbar", { name: "Daily backup" })[0]);
        const cells = row.getAllByRole("button");

        expect(cells.filter((cell) => cell.tabIndex === 0)).toEqual([cells[0]]);

        await user.click(cells[0]);
        await user.keyboard("{ArrowRight}");
        expect(cells[1]).toHaveFocus();

        await user.keyboard("{End}");
        expect(cells.at(-1)).toHaveFocus();
        expect(cells.filter((cell) => cell.tabIndex === 0)).toEqual([cells.at(-1)]);

        await user.keyboard("{Home}");
        expect(cells[0]).toHaveFocus();
    });

    it("selects the period dragged across the timeline", async () => {
        const onRangeSelect = jest.fn();
        const { screen, user } = rtlRender(<ZoomBySelection onRangeSelect={onRangeSelect} />);
        mockPlotRect();

        const row = screen.getAllByRole("toolbar", { name: "Daily backup" })[0];
        await user.pointer([
            { keys: "[MouseLeft>]", target: row, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 4 } },
            { target: row, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 2 } },
            { keys: "[/MouseLeft]", target: row, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 2 } },
        ]);

        const rangeStart = moment("2026-11-24T12:30:00").startOf("hour").subtract(23, "hours");
        const [{ start, end }] = onRangeSelect.mock.calls[0];
        expect(start.getTime()).toBeCloseTo(rangeStart.clone().add(6, "hours").valueOf(), -1);
        expect(end.getTime()).toBeCloseTo(rangeStart.clone().add(12, "hours").valueOf(), -1);
    });

    it("selects the period dragged across the time axis", async () => {
        const onRangeSelect = jest.fn();
        const { user } = rtlRender(<ZoomBySelection onRangeSelect={onRangeSelect} />);
        mockPlotRect();

        const axis = document.querySelector(".timeline-axis");
        await user.pointer([
            { keys: "[MouseLeft>]", target: axis, coords: { clientX: PLOT_LEFT_IN_PX } },
            { target: axis, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 4 } },
            { keys: "[/MouseLeft]", target: axis, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 4 } },
        ]);

        const rangeStart = moment("2026-11-24T12:30:00").startOf("hour").subtract(23, "hours");
        const [{ start, end }] = onRangeSelect.mock.calls[0];
        expect(start.getTime()).toBeCloseTo(rangeStart.valueOf(), -1);
        expect(end.getTime()).toBeCloseTo(rangeStart.clone().add(6, "hours").valueOf(), -1);
    });

    it("does not select a period when the names are resized", async () => {
        const onRangeSelect = jest.fn();
        const { screen, user } = rtlRender(<ZoomBySelection onRangeSelect={onRangeSelect} />);
        mockPlotRect();

        const resizer = screen.getByRole("separator", { name: "Width of the names" });
        await user.pointer([
            { keys: "[MouseLeft>]", target: resizer, coords: { clientX: PLOT_LEFT_IN_PX + 2 } },
            { target: resizer, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 4 } },
            { keys: "[/MouseLeft]", target: resizer, coords: { clientX: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX / 4 } },
        ]);

        expect(onRangeSelect).not.toHaveBeenCalled();
    });

    it("shows only the overlaps of a collapsed group", async () => {
        const { screen, user } = rtlRender(<Default />);

        const orders = within(
            within(screen.getByRole("group", { name: "Node A" })).getByRole("group", { name: "Orders" })
        );
        expect(orders.getByRole("toolbar", { name: "Daily backup" })).toBeInTheDocument();

        await user.click(orders.getByRole("button", { name: /^Orders/, expanded: true }));

        expect(orders.queryByRole("toolbar", { name: "Daily backup" })).not.toBeInTheDocument();
        expect(orders.getByRole("toolbar", { name: "Orders overlaps" })).toBeInTheDocument();
        expect(screen.getAllByRole("toolbar", { name: "Daily backup" }).length).toBeGreaterThan(0);
    });

    it("starts with the groups collapsed when there are many rows", async () => {
        const { screen, user } = rtlRender(<ManySubgroups />);

        expect(screen.queryByRole("toolbar", { name: "Daily backup" })).not.toBeInTheDocument();

        await user.click(screen.getAllByRole("button", { expanded: false })[0]);

        expect(screen.getAllByRole("toolbar", { name: "Daily backup" }).length).toBeGreaterThan(0);
    });

    it("expands and collapses the groups of all nodes at once", async () => {
        const { screen, user } = rtlRender(<ManySubgroups />);

        await user.click(screen.getByRole("button", { name: "Expand all" }));

        expect(screen.queryByRole("button", { expanded: false })).not.toBeInTheDocument();
        expect(within(screen.getByRole("group", { name: "Node B" })).getAllByText("Daily backup").length).toBe(12);

        await user.click(screen.getByRole("button", { name: "Collapse all" }));

        expect(screen.queryByRole("button", { expanded: true })).not.toBeInTheDocument();
        expect(screen.queryByText("Daily backup")).not.toBeInTheDocument();
    });

    it("offers to expand all groups when only some of them are expanded", async () => {
        const { screen, user } = rtlRender(<Default />);

        expect(screen.getByRole("button", { name: "Collapse all" })).toBeInTheDocument();

        await user.click(screen.getAllByRole("button", { expanded: true })[0]);

        expect(screen.getByRole("button", { name: "Expand all" })).toBeInTheDocument();
    });

    it("resizes the names with the keyboard and resets them on double-click", async () => {
        const { screen, user } = rtlRender(<Default />);
        const resizer = screen.getByRole("separator", { name: "Width of the names" });
        const defaultWidth = Number(resizer.getAttribute("aria-valuenow"));

        resizer.focus();
        await user.keyboard("{ArrowRight}{ArrowRight}");

        expect(Number(resizer.getAttribute("aria-valuenow"))).toBeGreaterThan(defaultWidth);

        await user.dblClick(resizer);

        expect(resizer).toHaveAttribute("aria-valuenow", String(defaultWidth));
    });

    it("shows the zoomed period in the breadcrumb and goes back to the whole period from it", async () => {
        const { screen, user } = rtlRender(<Default />);
        const timeRange = within(screen.getByRole("navigation", { name: "Time range" }));

        expect(timeRange.getByText("Last 24 hours")).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Zoom out" })).toBeDisabled();
        expect(screen.getByRole("button", { name: "Show the earlier period" })).toBeDisabled();

        await user.click(screen.getByRole("button", { name: "Zoom in" }));

        expect(timeRange.getByText("Nov 24, 01:00 - 13:00")).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Zoom out" })).toBeEnabled();
        expect(screen.getByRole("button", { name: "Show the later period" })).toBeDisabled();

        await user.click(screen.getByRole("button", { name: "Show the earliest period" }));

        expect(timeRange.getByText("Nov 23, 13:00 - Nov 24, 01:00")).toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Show the earlier period" })).toBeDisabled();

        await user.click(timeRange.getByRole("button", { name: "Last 24 hours" }));

        expect(timeRange.queryByRole("button")).not.toBeInTheDocument();
        expect(screen.getByRole("button", { name: "Zoom out" })).toBeDisabled();
    });
});

function mockPlotRect() {
    const plot = document.querySelector(".timeline-grid");
    jest.spyOn(plot, "getBoundingClientRect").mockReturnValue({
        x: PLOT_LEFT_IN_PX,
        y: 0,
        left: PLOT_LEFT_IN_PX,
        right: PLOT_LEFT_IN_PX + PLOT_WIDTH_IN_PX,
        top: 0,
        bottom: 100,
        width: PLOT_WIDTH_IN_PX,
        height: 100,
        toJSON: () => ({}),
    });
}
