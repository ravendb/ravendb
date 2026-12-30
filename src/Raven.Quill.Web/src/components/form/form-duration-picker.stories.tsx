import type { Meta, StoryObj } from "@storybook/react-vite";
import { useForm, useWatch } from "react-hook-form";
import { expect, userEvent, within } from "storybook/test";
import { Button } from "@/components/shadcn/ui/button";
import { Text } from "@/components/typography";
import { FormDurationPicker } from "./form-duration-picker";

type DurationFormData = { duration: number | null };

function DurationForm({ duration }: DurationFormData) {
    const { control, formState, reset } = useForm<DurationFormData>({ defaultValues: { duration } });
    const value = useWatch({ control, name: "duration" });

    return (
        <div className="flex max-w-sm flex-col gap-4 p-6">
            <FormDurationPicker control={control} name="duration" label="History expiration" />
            <Button type="button" variant="outline" className="self-start" onClick={() => reset()}>
                Reset
            </Button>
            <Text variant="muted">Value: {String(value)}</Text>
            <Text variant="muted">{formState.isDirty ? "Form is dirty" : "Form is pristine"}</Text>
        </div>
    );
}

const meta = {
    title: "Components/FormDurationPicker",
    component: DurationForm,
    args: { duration: 3600 },
} satisfies Meta<typeof DurationForm>;

export default meta;

type Story = StoryObj<typeof meta>;

export const Default: Story = {};

export const Empty: Story = {
    args: { duration: null },
};

export const ReadsTypedDuration: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });

        await userEvent.clear(input);
        await userEvent.type(input, "1 hour 30 min{Enter}");

        expect(input).toHaveValue("1h 30m");
        expect(canvas.getByText("Value: 5400")).toBeInTheDocument();
        expect(canvas.getByText("Form is dirty")).toBeInTheDocument();
    },
};

export const KeepsLastDurationForUnreadableText: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });

        await userEvent.type(input, "x{Enter}");

        expect(input).toHaveValue("1h");
        expect(canvas.getByText("Value: 3600")).toBeInTheDocument();
    },
};

export const PicksDurationFromList: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });

        await userEvent.click(input);
        const minutes = within(canvas.getByRole("dialog", { name: "Choose duration" })).getByRole("list", {
            name: "Minutes",
        });
        await userEvent.click(within(minutes).getByRole("button", { name: "15" }));

        expect(input).toHaveValue("1h 15m");
        expect(canvas.getByText("Value: 4500")).toBeInTheDocument();
    },
};

export const PicksDurationWithArrowKeys: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });

        await userEvent.click(input);
        await userEvent.keyboard("{ArrowDown}{ArrowRight}{ArrowDown}{Enter}");
        expect(canvas.getByText("Value: 7200")).toBeInTheDocument();

        await userEvent.keyboard("{Escape}");

        expect(input).toHaveFocus();
        expect(input).toHaveValue("2h");
        expect(canvas.queryByRole("dialog", { name: "Choose duration" })).not.toBeInTheDocument();
    },
};

export const ShowsValueAgainAfterReset: Story = {
    tags: ["test-only"],
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });

        await userEvent.clear(input);
        await userEvent.type(input, "2h{Enter}");
        await userEvent.click(canvas.getByRole("button", { name: "Reset" }));

        expect(input).toHaveValue("1h");
        expect(canvas.getByText("Value: 3600")).toBeInTheDocument();
    },
};

export const ShowsStoredSeconds: Story = {
    tags: ["test-only"],
    args: { duration: 90 },
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const input = canvas.getByRole("combobox", { name: "History expiration" });
        expect(input).toHaveValue("1m 30s");

        await userEvent.click(input);
        const dialog = canvas.getByRole("dialog", { name: "Choose duration" });
        expect(within(dialog).getByRole("list", { name: "Seconds" })).toBeInTheDocument();

        await userEvent.click(canvas.getByText("Form is pristine"));
        expect(canvas.getByText("Value: 90")).toBeInTheDocument();
    },
};
