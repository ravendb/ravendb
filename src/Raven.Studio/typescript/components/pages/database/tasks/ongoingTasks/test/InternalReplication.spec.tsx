import { composeStory } from "@storybook/react-webpack5";
import * as stories from "components/pages/database/tasks/ongoingTasks/stories/InternalReplication.stories";
import { act, rtlRender, waitFor } from "test/rtlTestUtils";
import React from "react";
import { mockServices } from "test/mocks/services/MockServices";
import { TasksStubs } from "test/stubs/TasksStubs";
import TasksService from "components/services/TasksService";

describe("Internal Replication", function () {
    it("can render", async () => {
        const Story = composeStory(stories.Default, stories.default);

        const { screen, fireClick } = rtlRender(<Story />);
        const container = screen;
        expect(await container.findByRole("heading", { name: /Internal Replication/ })).toBeInTheDocument();

        const detailsBtn = await container.findByTitle(/Click for details/);

        await fireClick(detailsBtn);

        expect(await container.findByText(/Last DB Etag/)).toBeInTheDocument();
        expect(await container.findByText(/Last Sent Etag/)).toBeInTheDocument();

        expect(await container.findAllByText(/Running/)).toHaveLength(6);
        const progressCircles = container.queryAllByClassName("progress-circle");
        expect(progressCircles.length).toBeGreaterThan(0);
        await fireClick(progressCircles[0]);

        const expandDebugInfoBtn = await screen.findByText(/Expand/);
        await fireClick(expandDebugInfoBtn);

        expect(await screen.findByText(/Source database CV/)).toBeInTheDocument();
    });

    it("can calculate the exact progress in the progress details panel", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const getInternalReplicationProgress = jest.mocked(
            mockServices.tasksService.mock.getInternalReplicationProgress
        );

        try {
            const Story = composeStory(stories.Default, stories.default);

            const { screen, fireClick } = rtlRender(<Story />);
            await fireClick(await screen.findByTitle(/Click for details/));
            expect(await screen.findAllByText(/Running/)).toHaveLength(6);

            const estimatedProgress = TasksStubs.getInternalReplicationTasksProgress();
            estimatedProgress.Results.forEach((x) => x.ProcessesProgress.forEach((p) => (p.Estimated = true)));
            const exactProgress = TasksStubs.getInternalReplicationTasksProgress();
            getInternalReplicationProgress.mockImplementation(
                async (...args: Parameters<TasksService["getInternalReplicationProgress"]>) => {
                    const [, , , exact] = args;
                    return exact ? exactProgress : estimatedProgress;
                }
            );

            // the next periodic refresh brings the estimated progress
            await act(async () => {
                await jest.advanceTimersByTimeAsync(10_000);
            });
            await waitFor(() =>
                expect(getInternalReplicationProgress).toHaveBeenLastCalledWith(
                    expect.any(String),
                    expect.anything(),
                    false
                )
            );

            const progressCircles = screen.queryAllByClassName("progress-circle");
            await fireClick(progressCircles[0]);

            expect(await screen.findByText("(~)")).toBeInTheDocument();

            await fireClick(await screen.findByText("calculate exact counts"));

            expect(getInternalReplicationProgress).toHaveBeenLastCalledWith(
                expect.any(String),
                expect.anything(),
                true,
                true
            );
            await waitFor(() => expect(screen.queryByText("(~)")).not.toBeInTheDocument());
        } finally {
            getInternalReplicationProgress.mockReset();
            jest.useRealTimers();
        }
    });
});
