import { composeStories } from "@storybook/react-webpack5";
import moment from "moment";
import { rtlRender, within } from "test/rtlTestUtils";
import * as stories from "./Timeline.stories";

const { Default, ZoomBySelection } = composeStories(stories);

const PLOT_LEFT_IN_PX = 100;
const PLOT_WIDTH_IN_PX = 400;

describe("Timeline", () => {
    it("moves between the cells of a row with the arrow keys and leaves one tab stop in the row", async () => {
        const { screen, user } = rtlRender(<Default />);

        const row = within(screen.getAllByRole("toolbar", { name: "Daily backup, Backup" })[0]);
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

        const row = screen.getAllByRole("toolbar", { name: "Daily backup, Backup" })[0];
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
