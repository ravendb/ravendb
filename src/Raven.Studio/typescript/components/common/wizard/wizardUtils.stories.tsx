import Button from "react-bootstrap/Button";
import { Meta, StoryObj } from "@storybook/react-webpack5";
import { screen, userEvent } from "storybook/test";
import { withBootstrap5, withForceRerender, withStorybookContexts } from "test/storybookTestUtils";
import { ConditionalPopover } from "components/common/ConditionalPopover";
import { Icon } from "components/common/Icon";
import { useStudioTranslation } from "hooks/useStudioTranslation";
import { wizardUtils } from "./wizardUtils";

interface RequiredFieldsStoryArgs {
    missingFieldsCount: number;
    hasLongLabels: boolean;
    containerWidth: number | null;
}

const FIELD_LABELS = ["Backup type", "Responsible node", "Max read operations per second", "Encryption key"];

const LONG_LABEL_SUFFIX = " for the production orders database in the European region";

function RequiredFieldsStory({ missingFieldsCount, hasLongLabels, containerWidth }: RequiredFieldsStoryArgs) {
    const commonT = useStudioTranslation("common");

    const requiredFieldsCondition = wizardUtils.getRequiredFieldsCondition(
        FIELD_LABELS.map((label, idx) => ({
            label: hasLongLabels ? label + LONG_LABEL_SUFFIX : label,
            isMissing: idx < missingFieldsCount,
        }))
    );

    return (
        <div className="d-flex justify-content-end p-4" style={{ marginTop: 260, width: containerWidth ?? undefined }}>
            <ConditionalPopover conditions={requiredFieldsCondition} popoverPlacement="top">
                <Button variant="primary" className="rounded-pill" disabled={requiredFieldsCondition.isActive}>
                    {commonT("next")}
                    <Icon icon="arrow-right" margin="ms-1" />
                </Button>
            </ConditionalPopover>
        </div>
    );
}

export default {
    title: "Bits/Wizard/RequiredFields",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    args: {
        missingFieldsCount: 2,
        hasLongLabels: false,
        containerWidth: null,
    },
    argTypes: {
        missingFieldsCount: { control: { type: "range", min: 0, max: FIELD_LABELS.length } },
    },
    render: (args) => <RequiredFieldsStory {...args} />,
    play: async ({ canvas, args }) => {
        const nextButton = await canvas.findByRole("button");
        await userEvent.hover(nextButton.parentElement);

        if (args.missingFieldsCount > 0) {
            await screen.findByRole("tooltip");
        }
    },
} satisfies Meta<RequiredFieldsStoryArgs>;

type Story = StoryObj<RequiredFieldsStoryArgs>;

export const Default: Story = {};

export const OneMissingField: Story = {
    args: { missingFieldsCount: 1 },
};

export const NoMissingFields: Story = {
    args: { missingFieldsCount: 0 },
};

export const LongLabels: Story = {
    args: { missingFieldsCount: FIELD_LABELS.length, hasLongLabels: true },
};

export const Narrow: Story = {
    args: { missingFieldsCount: FIELD_LABELS.length, hasLongLabels: true, containerWidth: 200 },
};
