import { rtlRender } from "test/rtlTestUtils";
import { act, waitFor } from "@testing-library/react";
import { FormProvider, useForm } from "react-hook-form";
import { AddAnotherNode, SetupWizardNodeAddressStep } from "components/setupWizard/steps/SetupWizardNodeAddressStep";
import { SetupWizardFormData } from "components/setupWizard/setupWizardValidation";
import { setupWizardFormDefaultValues } from "components/setupWizard/utils/setupWizardFormDefaultValues";
import { mockServices } from "test/mocks/services/MockServices";

type SetupWizardNode = SetupWizardFormData["nodeAddressStep"]["nodes"][number];

const DNS_NAME = "a.example.test";

function NodeAddressStepWithOwnCertificate({ nodes }: { nodes: SetupWizardNode[] }) {
    const form = useForm<SetupWizardFormData>({
        defaultValues: {
            ...setupWizardFormDefaultValues,
            securityStep: { securityOption: "ownCertificate" },
            selfSignedCertificateStep: {
                ...setupWizardFormDefaultValues.selfSignedCertificateStep,
                cns: [DNS_NAME],
                isWildcardCertificate: false,
            },
            nodeAddressStep: { nodes },
        },
    });

    return (
        <FormProvider {...form}>
            <SetupWizardNodeAddressStep />
        </FormProvider>
    );
}

describe("SetupWizardNodeAddressStep", () => {
    it("revalidates DNS name uniqueness when HTTPS port changes", async () => {
        mockServices.setupWizardService.withGetSetupParameters();

        const node = (nodeTag: string, httpPort: number): SetupWizardNode => ({
            nodeTag,
            dnsName: DNS_NAME,
            httpPort,
            tcpPort: 38888,
            ipAddress: [{ ipAddress: "127.0.0.1" }],
        });

        const { screen, fillInput } = rtlRender(
            <NodeAddressStepWithOwnCertificate nodes={[node("A", 443), node("B", 8443)]} />
        );

        const nodeBHttpPortInput = (await screen.findAllByPlaceholderText("Default: 443"))[1];
        const uniquenessError = "DNS name and HTTPS port must be unique across nodes";

        await fillInput(nodeBHttpPortInput, "443");
        expect(await screen.findByText(uniquenessError)).toBeInTheDocument();

        await fillInput(nodeBHttpPortInput, "8443");
        await waitFor(() => expect(screen.queryByText(uniquenessError)).not.toBeInTheDocument());
        expect(screen.getAllByRole("button", { name: /Save/ })[1]).toBeEnabled();
    });
});

function AddAnotherNodeWithoutLicense({ nodes }: { nodes: SetupWizardNode[] }) {
    const form = useForm<SetupWizardFormData>({
        defaultValues: { ...setupWizardFormDefaultValues, nodeAddressStep: { nodes } },
    });

    return (
        <FormProvider {...form}>
            <AddAnotherNode onAddNode={() => null} />
        </FormProvider>
    );
}

describe("AddAnotherNode", () => {
    beforeEach(() => {
        jest.useFakeTimers({ advanceTimers: true });
    });

    afterEach(() => {
        jest.useRealTimers();
    });

    async function hoverAddNodeButton(nodes: SetupWizardNode[]) {
        const { screen, user } = rtlRender(<AddAnotherNodeWithoutLicense nodes={nodes} />);

        const addNodeButton = screen.getByRole("button", { name: /Add another node/ });
        await user.hover(addNodeButton);
        await act(async () => {
            jest.runOnlyPendingTimers();
        });

        return { screen, addNodeButton };
    }

    it("does not show the license limit popover when no node is configured", async () => {
        const { screen, addNodeButton } = await hoverAddNodeButton([]);

        expect(addNodeButton).toBeEnabled();
        expect(screen.queryByText(/single-node cluster/)).not.toBeInTheDocument();
    });

    it("shows the license limit popover when the only allowed node is configured", async () => {
        const { screen, addNodeButton } = await hoverAddNodeButton([{ nodeTag: "A" }]);

        expect(addNodeButton).toBeDisabled();
        expect(screen.getByText(/single-node cluster/)).toBeInTheDocument();
    });
});
