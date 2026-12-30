import { act, rtlRender, waitFor } from "test/rtlTestUtils";
import React from "react";
import { mockServices } from "test/mocks/services/MockServices";
import { IndexesStubs } from "test/stubs/IndexesStubs";
import messagePublisher from "common/messagePublisher";
import IndexesService from "components/services/IndexesService";
import { composeStories } from "@storybook/react-webpack5";

import * as stories from "./IndexesPage.stories";
import IndexProgress = Raven.Client.Documents.Indexes.IndexProgress;

const {
    EmptyView,
    SampleDataCluster,
    FaultyIndexSharded,
    FaultyIndexSingleNode,
    IdleIndex,
    IdleIndexStillIndexing,
    LicenseLimits: CommunityLimits,
    StaleIndexWithEstimatedProgress,
} = composeStories(stories);

describe("IndexesPage", function () {
    it("can render empty view", async () => {
        const { screen } = rtlRender(<EmptyView />);

        await screen.findByText(/No indexes have been created for this database/i);
    });

    it("can render", async () => {
        const { screen } = rtlRender(<SampleDataCluster />);

        await screen.findByText("Orders/ByCompany");
        await screen.findByText("ReplacementOf/Orders/ByCompany");
        const deleteButtons = await screen.findAllByTitle(/Delete the index/i);
        expect(deleteButtons.length).toBeGreaterThanOrEqual(1);
    });

    it("can show search engine - corax", async () => {
        const { screen, getQueriesForElement } = rtlRender(<SampleDataCluster />);

        const orderTotals = await screen.findByText("Orders/ByCompany");
        const indexItem = orderTotals.closest(".rich-panel-item");
        const indexItemSelectors = getQueriesForElement(indexItem);

        expect(await indexItemSelectors.findByText(/Corax/)).toBeInTheDocument();
    });

    it("can open faulty index - sharded", async () => {
        const { screen } = rtlRender(<FaultyIndexSharded />);

        const openFaultyButtons = await screen.findAllByText(/Open faulty index/);
        expect(openFaultyButtons.length).toBeGreaterThan(0);

        expect(screen.queryByText(/Set State/)).not.toBeInTheDocument();
    });

    it("can open faulty index - single node", async () => {
        const { screen } = rtlRender(<FaultyIndexSingleNode />);

        const openFaultyButtons = await screen.findAllByText(/Open faulty index/);
        expect(openFaultyButtons).toHaveLength(2);

        expect(screen.queryByText(/Set State/)).not.toBeInTheDocument();
    });

    it("can show idle index that is up to date", async () => {
        const { screen, getQueriesForElement } = rtlRender(<IdleIndex />);

        const indexName = await screen.findByText("Auto/Orders/ByCompany");
        const indexItem = getQueriesForElement(indexName.closest(".rich-panel-item"));

        expect(indexItem.getAllByText("Idle")).toHaveLength(2);
        expect(indexItem.getAllByClassName("icon-check")).toHaveLength(2);
        expect(indexItem.getAllByClassName("icon-info")).toHaveLength(2);
    });

    it("can show idle index that is still indexing as running", async () => {
        const { screen, getQueriesForElement } = rtlRender(<IdleIndexStillIndexing />);

        const indexName = await screen.findByText("Auto/Orders/ByEmployee");
        const indexItem = getQueriesForElement(indexName.closest(".rich-panel-item"));

        expect(indexItem.getAllByText("Running")).toHaveLength(2);
        expect(indexItem.queryByText("Idle")).not.toBeInTheDocument();
        expect(indexItem.queryByClassName("icon-check")).not.toBeInTheDocument();
        expect(indexItem.getAllByClassName("icon-info")).toHaveLength(2);
    });

    it("can show community limits", async () => {
        const { screen } = rtlRender(<CommunityLimits />);

        expect(await screen.findByText(/Cluster is reaching/)).toBeInTheDocument();
        expect(screen.getByText(/Database is reaching/)).toBeInTheDocument();
    });

    it("can request the exact progress of a stale index", async () => {
        const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

        await screen.findByText("StaleInProgress");

        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);
        await waitFor(() => expect(getProgress).toHaveBeenCalled());

        // the periodic refresh is not scoped to any index, so the server reports every stale index
        expect(getProgress).toHaveBeenLastCalledWith(expect.any(String), expect.anything(), null, false, []);

        const distributionItems = screen.queryAllByClassName("distribution-item");
        expect(distributionItems.length).toBeGreaterThan(0);
        await user.hover(distributionItems[0]);

        expect(await screen.findByText("(~)")).toBeInTheDocument();

        await fireClick(await screen.findByText("show exact counts"));

        await waitFor(() =>
            expect(getProgress).toHaveBeenLastCalledWith(
                expect.any(String),
                expect.anything(),
                ["StaleInProgress"],
                true
            )
        );
        expect(await screen.findByText("show estimated counts")).toBeInTheDocument();
    });

    it("skips the indexes with exact progress in the estimated progress request", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));
            expect(await screen.findByText("show estimated counts")).toBeInTheDocument();

            // the async variant also flushes the requests started by the refresh, so their results are applied inside act
            await act(async () => {
                await jest.advanceTimersByTimeAsync(15_000);
            });

            await waitFor(() =>
                expect(getProgress).toHaveBeenCalledWith(expect.any(String), expect.anything(), null, false, [
                    "StaleInProgress",
                ])
            );
        } finally {
            jest.useRealTimers();
        }
    });

    it("keeps the estimated counts when the exact progress request fails", async () => {
        const reportError = jest.spyOn(messagePublisher, "reportError").mockImplementation(() => {});
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const [, staleProgress] = IndexesStubs.getStaleInProgressIndex();
            getProgress.mockImplementation((...args: Parameters<IndexesService["getProgress"]>) => {
                const [, , , exact] = args;
                return exact ? Promise.reject({ responseText: "timeout" }) : Promise.resolve([staleProgress]);
            });

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));

            await waitFor(() => expect(reportError).toHaveBeenCalled());

            // the toggle is reverted, so the link still offers the exact counts
            expect(await screen.findByText("show exact counts")).toBeInTheDocument();
            expect(screen.queryByText("show estimated counts")).not.toBeInTheDocument();
        } finally {
            reportError.mockRestore();
            getProgress.mockReset();
        }
    });

    it("does not send a second exact progress request while the first is pending", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const [, staleProgress] = IndexesStubs.getStaleInProgressIndex();
            let resolveExactRequest: (progress: IndexProgress[]) => void;
            let exactCalls = 0;
            let estimatedCalls = 0;
            getProgress.mockImplementation((...args: Parameters<IndexesService["getProgress"]>) => {
                const [, , , exact] = args;
                if (exact) {
                    exactCalls++;
                    return new Promise<IndexProgress[]>((resolve) => (resolveExactRequest = resolve));
                }
                estimatedCalls++;
                return Promise.resolve([staleProgress]);
            });

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));
            await waitFor(() => expect(exactCalls).toBe(1));

            act(() => {
                jest.advanceTimersByTime(15_000);
            });
            await waitFor(() => expect(estimatedCalls).toBeGreaterThan(0));
            expect(exactCalls).toBe(1);

            await act(async () => resolveExactRequest([staleProgress]));

            act(() => {
                jest.advanceTimersByTime(15_000);
            });
            await waitFor(() => expect(exactCalls).toBe(2));
        } finally {
            getProgress.mockReset();
            jest.useRealTimers();
        }
    });

    it("waits for the pending exact progress request before sending the next one from the toggle", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const [, staleProgress] = IndexesStubs.getStaleInProgressIndex();
            const exactRequests: Array<(progress: IndexProgress[]) => void> = [];
            getProgress.mockImplementation((...args: Parameters<IndexesService["getProgress"]>) => {
                const [, , , exact] = args;
                if (exact) {
                    return new Promise<IndexProgress[]>((resolve) => exactRequests.push(resolve));
                }
                return Promise.resolve([staleProgress]);
            });

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));
            await waitFor(() => expect(exactRequests).toHaveLength(1));
            await act(async () => exactRequests[0]([staleProgress]));

            act(() => {
                jest.advanceTimersByTime(15_000);
            });
            await waitFor(() => expect(exactRequests).toHaveLength(2));

            await fireClick(await screen.findByText("show estimated counts"));
            await fireClick(await screen.findByText("show exact counts"));

            expect(exactRequests).toHaveLength(2);

            await act(async () => exactRequests[1]([staleProgress]));
            await waitFor(() => expect(exactRequests).toHaveLength(3));
        } finally {
            getProgress.mockReset();
            jest.useRealTimers();
        }
    });

    it("keeps the exact counts when a refresh started before the toggle completes after it", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const [, estimatedProgress] = IndexesStubs.getStaleInProgressIndex();
            const [, exactProgress] = IndexesStubs.getStaleInProgressIndex();
            Object.values(exactProgress.Collections).forEach((x) => (x.Estimated = false));

            let resolveRefresh: (progress: IndexProgress[]) => void;
            getProgress.mockImplementation((...args: Parameters<IndexesService["getProgress"]>) => {
                const [, , , exact] = args;
                return exact
                    ? Promise.resolve([exactProgress])
                    : new Promise<IndexProgress[]>((resolve) => (resolveRefresh = resolve));
            });

            act(() => {
                jest.advanceTimersByTime(15_000);
            });
            await waitFor(() => expect(resolveRefresh).toBeDefined());

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));
            expect(await screen.findByText("show estimated counts")).toBeInTheDocument();
            await waitFor(() => expect(screen.queryByText("(~)")).not.toBeInTheDocument());

            await act(async () => resolveRefresh([estimatedProgress]));

            expect(screen.queryByText("(~)")).not.toBeInTheDocument();
        } finally {
            getProgress.mockReset();
            jest.useRealTimers();
        }
    });

    it("falls back to the estimated counts when a periodic exact progress refresh fails", async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const reportError = jest.spyOn(messagePublisher, "reportError").mockImplementation(() => {});
        const getProgress = jest.mocked(mockServices.indexesService.mock.getProgress);

        try {
            const { screen, fireClick, user } = rtlRender(<StaleIndexWithEstimatedProgress />);

            await screen.findByText("StaleInProgress");

            const distributionItems = screen.queryAllByClassName("distribution-item");
            await user.hover(distributionItems[0]);

            await fireClick(await screen.findByText("show exact counts"));
            expect(await screen.findByText("show estimated counts")).toBeInTheDocument();

            const [, staleProgress] = IndexesStubs.getStaleInProgressIndex();
            getProgress.mockImplementation((...args: Parameters<IndexesService["getProgress"]>) => {
                const [, , , exact] = args;
                return exact ? Promise.reject({ responseText: "timeout" }) : Promise.resolve([staleProgress]);
            });

            act(() => {
                jest.advanceTimersByTime(15_000);
            });

            await waitFor(() => expect(reportError).toHaveBeenCalled());

            expect(await screen.findByText("show exact counts")).toBeInTheDocument();
            expect(screen.queryByText(/Unable to load index status/)).not.toBeInTheDocument();
        } finally {
            reportError.mockRestore();
            getProgress.mockReset();
            jest.useRealTimers();
        }
    });
});
