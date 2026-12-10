import { Meta, StoryObj } from "@storybook/react-webpack5";
import classNames from "classnames";
import { withBootstrap5, withStorybookContexts } from "test/storybookTestUtils";
import { ResultTable } from "./ResultTable";

interface ResultTableStoryArgs {
    hasNestedRows: boolean;
    hasLongValues: boolean;
    isNarrow: boolean;
}

interface ResultRow {
    name: string;
    status: string;
    readCount: number;
    errorsCount: number;
    isNested?: boolean;
}

const LONG_STATUS = "Skipped, because the destination does not accept the items of this type in the selected version";

export default {
    title: "Bits/Result Table",
    decorators: [withStorybookContexts, withBootstrap5],
    render: ({ hasNestedRows, hasLongValues, isNarrow }) => (
        <div style={{ maxWidth: isNarrow ? 420 : 800 }}>
            <ResultTable>
                <thead>
                    <tr>
                        <th></th>
                        <th>Status</th>
                        <th>Read</th>
                        <th>Errors</th>
                    </tr>
                </thead>
                <tbody>
                    {getRows(hasNestedRows, hasLongValues).map((row) => (
                        <tr key={row.name} className={classNames({ "result-table-nested": row.isNested })}>
                            <td className={classNames("result-table-name", { "ps-4": row.isNested })}>{row.name}</td>
                            <td>{row.status}</td>
                            <td>{row.readCount.toLocaleString()}</td>
                            <td>{row.errorsCount.toLocaleString()}</td>
                        </tr>
                    ))}
                </tbody>
            </ResultTable>
        </div>
    ),
    args: {
        hasNestedRows: false,
        hasLongValues: false,
        isNarrow: false,
    },
} satisfies Meta<ResultTableStoryArgs>;

type Story = StoryObj<ResultTableStoryArgs>;

export const Default: Story = {};

export const NestedRows: Story = {
    args: { hasNestedRows: true },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const Narrow: Story = {
    args: { isNarrow: true, hasLongValues: true },
};

function getRows(hasNestedRows: boolean, hasLongValues: boolean): ResultRow[] {
    const nestedRows: ResultRow[] = [
        { name: "Attachments", status: "Processed", readCount: 1_520, errorsCount: 0, isNested: true },
        { name: "Counters", status: "Processed", readCount: 86_412, errorsCount: 0, isNested: true },
    ];

    return [
        { name: "Documents", status: "Processed", readCount: 1_234_567, errorsCount: 0 },
        ...(hasNestedRows ? nestedRows : []),
        { name: "Revisions", status: hasLongValues ? LONG_STATUS : "Skipped", readCount: 0, errorsCount: 0 },
        { name: "Indexes", status: "Processed", readCount: 42, errorsCount: 3 },
    ];
}
