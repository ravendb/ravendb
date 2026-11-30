import { Meta, StoryObj } from "@storybook/react-webpack5";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import { BackupHistoryStubs } from "test/stubs/BackupHistoryStubs";
import { SmugglerResultCounts, SmugglerResultTable } from "./SmugglerResultTable";

interface SmugglerResultTableStoryArgs {
    isInProgress: boolean;
    isFailed: boolean;
    isSnapshot: boolean;
    hasErrors: boolean;
    isNarrow: boolean;
}

export default {
    title: "Bits/Smuggler Result Table",
    decorators: [withStorybookContexts, withBootstrap5],
    render: ({ isInProgress, isFailed, isSnapshot, hasErrors, isNarrow }) => (
        <div style={{ maxWidth: isNarrow ? 420 : 800 }}>
            <SmugglerResultTable
                progress={getProgress({ isInProgress, isFailed, isSnapshot, hasErrors })}
                isInProgress={isInProgress}
            />
        </div>
    ),
    args: {
        isInProgress: false,
        isFailed: false,
        isSnapshot: false,
        hasErrors: false,
        isNarrow: false,
    },
} satisfies Meta<SmugglerResultTableStoryArgs>;

type Story = StoryObj<SmugglerResultTableStoryArgs>;

export const Default: Story = {};

export const InProgress: Story = {
    args: { isInProgress: true },
};

export const NotProcessed: Story = {
    args: { isFailed: true },
};

export const ProcessedWithErrors: Story = {
    args: { hasErrors: true },
};

export const Snapshot: Story = {
    args: { isSnapshot: true },
};

export const Narrow: Story = {
    args: { isNarrow: true },
};

function getProgress({
    isInProgress,
    isFailed,
    isSnapshot,
    hasErrors,
}: Omit<SmugglerResultTableStoryArgs, "isNarrow">): SmugglerResultCounts {
    const result = BackupHistoryStubs.backupResult({ isSnapshot, isFailed: isFailed || isInProgress });

    if (isInProgress) {
        return {
            ...result,
            RevisionDocuments: { ...result.RevisionDocuments, StartTime: "2026-11-26T11:03:05.000Z", ReadCount: 2_048 },
        };
    }

    if (hasErrors) {
        return {
            ...result,
            Documents: { ...result.Documents, ErroredCount: 12 },
            TimeSeries: { ...result.TimeSeries, ErroredCount: 3 },
        };
    }

    return result;
}
