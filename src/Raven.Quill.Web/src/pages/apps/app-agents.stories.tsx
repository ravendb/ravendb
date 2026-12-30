import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent, within } from "storybook/test";
import { agentsMocks } from "@/mocks/agents-mocks";
import {
    builtAgentPlanEntries,
    getAgentPlannerMockPlan,
    resetAgentPlannerMock,
    sampleAgentScenarios,
} from "@/mocks/ai-agent-planner-mocks";
import { mockHandlers } from "@/mocks/default-mocks";
import { AppAgents } from "./app-agents";

const meta = {
    title: "Apps/Agents",
    component: AppAgents,
    parameters: {
        page: {},
        router: { initialPath: "/apps/demo", path: "/apps/:slug" },
    },
} satisfies Meta<typeof AppAgents>;

export default meta;

type Story = StoryObj<typeof meta>;

export const Default: Story = {};

export const Empty: Story = {
    parameters: {
        msw: mockHandlers({
            agents: [agentsMocks.list([])],
        }),
    },
};

// Add agent discards the app's AI Agent plan before it opens the wizard, so the planner starts a new plan there.
export const AddAgentStartsNewPlan: Story = {
    tags: ["test-only"],
    beforeEach: () => resetAgentPlannerMock({ scenarios: sampleAgentScenarios, entries: builtAgentPlanEntries() }),
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(await canvas.findByRole("button", { name: "Add agent" }));

        await canvas.findByText(/navigated to \/apps\/demo\/capability\/add,/);
        expect(getAgentPlannerMockPlan().plan.entries).toEqual({});
        expect(getAgentPlannerMockPlan().proposal).toBeNull();
    },
};
