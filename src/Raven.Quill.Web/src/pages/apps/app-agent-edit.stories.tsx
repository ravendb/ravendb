import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent, waitFor, within } from "storybook/test";
import type { EditAgentRequest } from "@/api/generated/server-api";
import { agentsMocks, sampleAgentConfiguration } from "@/mocks/agents-mocks";
import { apiHttp } from "@/mocks/api-http";
import { mockHandlers } from "@/mocks/default-mocks";
import { AppAgentEdit } from "./app-agent-edit";

const meta = {
    title: "Apps/Edit agent",
    component: AppAgentEdit,
    parameters: {
        page: {},
        router: {
            initialPath: `/apps/demo/agents/${encodeURIComponent("agents/sales")}/edit`,
            path: "/apps/:slug/agents/:agentId/edit",
        },
    },
} satisfies Meta<typeof AppAgentEdit>;

export default meta;

type Story = StoryObj<typeof meta>;

export const Default: Story = {};

const savedEdits: EditAgentRequest[] = [];

const recordEdit = apiHttp.post("/api/apps/{slug}/agent", async ({ request, response }) => {
    savedEdits.push(await request.json());
    return response(200).json({ agentId: "agents/sales" });
});

const DAY_IN_SECONDS = 24 * 60 * 60;

export const SavesAgentSettings: Story = {
    tags: ["test-only"],
    parameters: {
        msw: mockHandlers({ agents: [agentsMocks.list(), agentsMocks.get(), recordEdit] }),
    },
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        savedEdits.length = 0;

        const iterations = await canvas.findByLabelText("Max model iterations per prompt");
        expect(iterations).toHaveValue(8);
        await userEvent.clear(iterations);
        await userEvent.type(iterations, "4");

        const expiration = canvas.getByLabelText("History expiration");
        expect(expiration).toHaveValue("30d");
        await userEvent.clear(expiration);
        await userEvent.type(expiration, "7 days{Enter}");
        expect(expiration).toHaveValue("7d");

        await userEvent.click(canvas.getByRole("button", { name: "Save changes" }));

        await waitFor(() => expect(savedEdits).toHaveLength(1));
        const { configuration } = savedEdits[0];
        expect(configuration.maxModelIterationsPerCall).toBe(4);
        expect(configuration.chatTrimming).toEqual({
            ...sampleAgentConfiguration.chatTrimming,
            history: { historyExpirationInSec: 7 * DAY_IN_SECONDS },
        });
        expect(configuration.sampleObject).toBe(sampleAgentConfiguration.sampleObject);
        expect(configuration.queries?.map((query) => query.strict)).toEqual([false, true]);
    },
};

export const RejectsTokenLimitsInWrongOrder: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        const afterSummarization = await canvas.findByLabelText("Max tokens after summarization");
        await userEvent.clear(afterSummarization);
        await userEvent.type(afterSummarization, "40000");

        // once under the field and once behind the section's error icon
        expect(
            await canvas.findAllByText("Must be smaller than the max tokens before summarization (32768)"),
        ).toHaveLength(2);
    },
};

// A chat trimming error that depends on another field goes away when that field fixes it,
// but turning a switch on never shows an error on a field the user has not reached.
export const RevalidatesRelatedTrimmingFields: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const missingExpiration = "Enter how long to keep the history";

        const afterSummarization = await canvas.findByLabelText("Max tokens after summarization");
        await userEvent.clear(afterSummarization);
        await userEvent.type(afterSummarization, "40000");
        expect(
            await canvas.findAllByText("Must be smaller than the max tokens before summarization (32768)"),
        ).toHaveLength(2);

        const beforeSummarization = canvas.getByLabelText("Max tokens before summarization");
        await userEvent.clear(beforeSummarization);
        await userEvent.type(beforeSummarization, "50000");
        await waitFor(() => expect(canvas.queryByText(/^Must be smaller than/)).not.toBeInTheDocument());

        await userEvent.clear(canvas.getByLabelText("History expiration"));
        await userEvent.keyboard("{Enter}");
        expect(await canvas.findAllByText(missingExpiration)).toHaveLength(2);

        const expirationSwitch = canvas.getByRole("switch", { name: /^Set history expiration/ });
        await userEvent.click(expirationSwitch);
        await waitFor(() => expect(canvas.queryByText(missingExpiration)).not.toBeInTheDocument());

        await userEvent.click(expirationSwitch);
        expect(await canvas.findByLabelText("History expiration")).toHaveValue("");
        expect(canvas.queryByText(missingExpiration)).not.toBeInTheDocument();

        await userEvent.click(canvas.getByRole("button", { name: "Save changes" }));
        expect(await canvas.findAllByText(missingExpiration)).toHaveLength(2);
    },
};

export const StrictModeOnToolSchemas: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        await canvas.findByText("recent-orders");

        const editRecentOrders = canvas.getAllByRole("button", { name: "Edit" })[2];
        await userEvent.click(editRecentOrders);
        const editSearchProducts = canvas.getAllByRole("button", { name: "Edit" })[1];
        await userEvent.click(editSearchProducts);

        expect(canvas.getByRole("switch", { name: "Strict mode" })).toBeChecked();
        const lockedSwitch = canvas.getByRole("switch", { name: "Strict mode (always on for a generated schema)" });
        expect(lockedSwitch).toBeChecked();
        expect(lockedSwitch).toBeDisabled();
    },
};
