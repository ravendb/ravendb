import { composeStories } from "@storybook/react-webpack5";
import { rtlRender, within } from "test/rtlTestUtils";
import * as stories from "./Timeline.stories";

const { Default } = composeStories(stories);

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
});
