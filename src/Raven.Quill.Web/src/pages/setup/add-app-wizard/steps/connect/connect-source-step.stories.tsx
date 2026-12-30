import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent, waitFor, within } from "storybook/test";
import { defaultApiMocks, mockHandlers } from "@/mocks/default-mocks";
import { setupMocks } from "@/mocks/setup-mocks";
import { useSetupWizardStore } from "@/pages/setup/add-app-wizard/app-wizard-store";
import { AppWizardAtStep } from "@/pages/setup/add-app-wizard/stories/app-wizard-at-step";

const meta = {
    title: "Setup/Add App Wizard/Connect Source",
    parameters: {
        page: { bare: true },
    },
} satisfies Meta;

export default meta;

type Story = StoryObj<typeof meta>;

export const Default: Story = {
    render: () => <AppWizardAtStep initialStep="externalConnection" />,
    // Switching the database type applies its default port and leaves the other details untouched.
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(canvas.getByRole("button", { name: /sql server/i }));

        expect(canvas.getByLabelText(/port/i)).toHaveValue(1433);
        expect(canvas.getByLabelText(/host/i)).toHaveValue("localhost");
    },
};

export const Oracle: Story = {
    render: () => <AppWizardAtStep initialStep="externalConnection" />,
    // Oracle asks for a service name instead of a database, has no SSL choice, and writes one Data Source,
    // which the details read back.
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(canvas.getByRole("button", { name: /oracle/i }));

        expect(canvas.getByLabelText(/port/i)).toHaveValue(1521);
        expect(canvas.getByLabelText(/service name/i)).toHaveValue("acme_shop");
        expect(canvas.queryByText(/ssl\/tls/i)).not.toBeInTheDocument();

        await userEvent.click(canvas.getByRole("tab", { name: /connection string/i }));

        const connectionString = canvas.getByRole("textbox", { name: /connection string/i });
        expect(connectionString).toHaveValue("Data Source=localhost:1521/acme_shop;User Id=admin;Password=secret");

        await userEvent.clear(connectionString);
        await userEvent.type(connectionString, "Data Source=db.example.com:1522/SALES;User Id=C##RAVEN_CDC");
        await userEvent.click(canvas.getByRole("tab", { name: /connection details/i }));

        expect(canvas.getByLabelText(/host/i)).toHaveValue("db.example.com");
        expect(canvas.getByLabelText(/port/i)).toHaveValue(1522);
        expect(canvas.getByLabelText(/service name/i)).toHaveValue("SALES");
        expect(canvas.getByLabelText(/username/i)).toHaveValue("C##RAVEN_CDC");
    },
};

export const ProviderChangeClearsSchemas: Story = {
    tags: ["test-only"],
    render: () => (
        <AppWizardAtStep
            initialStep="externalConnection"
            seedStore={() => useSetupWizardStore.setState({ discoverSchemas: ["sales"], connectKey: "discovered" })}
        />
    ),
    // Schemas typed for one database type do not carry over to another, so Oracle discovers every schema.
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(canvas.getByRole("button", { name: /postgresql/i }));
        expect(useSetupWizardStore.getState()).toMatchObject({ discoverSchemas: ["sales"], connectKey: "discovered" });

        await userEvent.click(canvas.getByRole("button", { name: /oracle/i }));
        expect(useSetupWizardStore.getState()).toMatchObject({ discoverSchemas: [], connectKey: null });
    },
};

const SEEDED_CONNECTION_STRING = "Host=localhost;Port=5432;Database=acme_shop;Username=admin;Password=secret";

export const ConnectionString: Story = {
    render: () => (
        <AppWizardAtStep
            initialStep="externalConnection"
            seedOverride={(seed) => ({
                ...seed,
                externalConnection: {
                    ...seed.externalConnection,
                    mode: "raw",
                    connectionString: SEEDED_CONNECTION_STRING,
                },
            })}
        />
    ),
    // Switching the database type leaves the pasted connection string untouched.
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);

        await userEvent.click(canvas.getByRole("button", { name: /mysql/i }));

        expect(canvas.getByRole("textbox", { name: /connection string/i })).toHaveValue(SEEDED_CONNECTION_STRING);
    },
};

// Import is a header action next to the step title, and it no longer waits for an app name:
// the wizard endpoints get a draft slug until the operator provides a real one.
export const ImportConfiguration: Story = {
    render: () => (
        <AppWizardAtStep
            initialStep="externalConnection"
            seedOverride={(seed) => ({
                ...seed,
                externalConnection: { ...seed.externalConnection, appName: "", slug: "" },
            })}
        />
    ),
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const heading = canvas.getByRole("heading", { name: /connect to your source database/i });
        const importButton = canvas.getByRole("button", { name: /import configuration/i });

        expect(canvas.getByLabelText(/app name/i)).toHaveValue("");
        expect(importButton).toBeEnabled();

        expect(heading.closest("header")).toContainElement(importButton);
    },
};

const sqlServerStackFrames = [
    "System.Net.Dns.GetHostEntryOrAddressesCore(String hostName, Boolean justAddresses, AddressFamily addressFamily, Nullable`1 activityOrDefault)",
    "System.Net.Dns.GetHostAddresses(String hostNameOrAddress, AddressFamily family)",
    "Microsoft.Data.SqlClient.ManagedSni.SniCommon.GetDnsIpAddresses(String serverName)",
    "Microsoft.Data.SqlClient.ManagedSni.SniTcpHandle.Connect(String serverName, Int32 port, TimeSpan timeout, SqlConnectionIPAddressPreference ipPreference)",
    "Microsoft.Data.SqlClient.ManagedSni.SniTcpHandle..ctor(String serverName, Int32 port, Int64 timerExpire, Boolean parallel, SqlConnectionIPAddressPreference ipPreference, String cachedFQDN)",
    "Microsoft.Data.SqlClient.ManagedSni.SniProxy.CreateTcpHandle(DataSource details, Int64 timerExpire, Boolean parallel, SqlConnectionIPAddressPreference ipPreference)",
    "Microsoft.Data.SqlClient.ManagedSni.SniProxy.CreateConnectionHandle(String fullServerName, Int64 timerExpire, Byte[]& instanceName, Boolean flushCache, Boolean async)",
    "Microsoft.Data.SqlClient.Connection.TdsConnectionHandle.Connect(ServerInfo serverInfo, TimeoutTimer timeout, Boolean ignoreSniOpenTimeout)",
    "Microsoft.Data.SqlClient.SqlInternalConnectionTds.AttemptOneLogin(ServerInfo serverInfo, String newPassword, SecureString newSecurePassword, TimeoutTimer timeout)",
    "Microsoft.Data.SqlClient.SqlInternalConnectionTds.LoginNoFailover(ServerInfo serverInfo, String newPassword, SecureString newSecurePassword, Boolean redirectedUserInstance, SqlConnectionString connectionOptions, SqlCredential credential, TimeoutTimer timeout)",
    "Microsoft.Data.SqlClient.SqlInternalConnectionTds.OpenLoginEnlist(TimeoutTimer timeout, SqlConnectionString connectionOptions, SqlCredential credential, String newPassword, SecureString newSecurePassword, Boolean redirectedUserInstance)",
    "Microsoft.Data.SqlClient.SqlConnection.OpenAsync(CancellationToken cancellationToken)",
    "Raven.Server.Documents.ETL.Providers.SQL.RelationalWriters.SqlConnectionFactory.OpenAsync(String connectionString, CancellationToken token)",
    "Raven.Quill.Wizard.SourceConnector.ConnectAsync(ConnectRequest request, CancellationToken token)",
];

const importConnectFailureHandlers = {
    setup: [
        setupMocks.connect({
            success: false,
            errors: [
                {
                    message:
                        "Could not connect to the source database. Check that the host and port are reachable, " +
                        "the database name is correct, and the credentials are valid. " +
                        "A network-related or instance-specific error occurred while establishing a connection to SQL Server. " +
                        "The server was not found or was not accessible. Verify that the instance name is correct and that " +
                        "SQL Server is configured to allow remote connections. (provider: TCP Provider, error: 35 - An internal exception was caught)",
                    details: [
                        "Microsoft.Data.SqlClient.SqlException (0x80131904): A network-related or instance-specific error occurred " +
                            "while establishing a connection to SQL Server. The server was not found or was not accessible.",
                        " ---> System.Net.Sockets.SocketException (00000005, 0xFFFDFFFF): Name or service not known",
                        ...sqlServerStackFrames.map((frame) => `   at ${frame}`),
                        "   --- End of inner exception stack trace ---",
                        ...sqlServerStackFrames.map((frame) => `   at ${frame}`),
                    ].join("\n"),
                },
            ],
        }),
        ...defaultApiMocks.setup,
    ],
};

const importConfigFile = new File(
    [
        JSON.stringify({
            provider: "SqlClient",
            connectionString: "Server=wrong-instance-name,1433;Database=Northwind;User Id=sa;Password=secret",
            tables: [{ sourceTableSchema: "dbo", sourceTableName: "Orders", name: "Orders" }],
        }),
    ],
    "Quill-app-config.json",
    { type: "application/json" },
);

export const ImportConnectionErrorDetails: Story = {
    parameters: { msw: mockHandlers(importConnectFailureHandlers) },
    render: () => <AppWizardAtStep initialStep="externalConnection" />,
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const body = within(canvasElement.ownerDocument.body);

        await userEvent.click(canvas.getByRole("button", { name: /import configuration/i }));

        const dialog = await body.findByRole("dialog", { name: /import configuration/i });
        const fileInput = dialog.querySelector<HTMLInputElement>('input[type="file"]');

        expect(fileInput).not.toBeNull();
        await userEvent.upload(fileInput!, importConfigFile);

        const alert = await within(dialog).findByRole("alert");

        await userEvent.click(within(alert).getByRole("button", { name: /show details/i }));

        const details = await within(alert).findByText(/Microsoft\.Data\.SqlClient\.SqlException/);
        const detailsBlock = details.closest("pre")!;

        const windowHeight = canvasElement.ownerDocument.documentElement.clientHeight;

        await waitFor(() => expect(detailsBlock.scrollHeight).toBeGreaterThan(detailsBlock.clientHeight));
        expect(dialog.scrollHeight).toBeLessThan(windowHeight);
        expect(dialog.scrollHeight).toBeLessThanOrEqual(dialog.clientHeight);
        expect(alert.scrollHeight).toBeLessThanOrEqual(alert.clientHeight);
    },
};

const connectFailureHandlers = {
    setup: [
        setupMocks.connect({
            success: false,
            errors: [
                {
                    message:
                        "Could not connect to the source database. Check that the host and port are reachable, " +
                        "the database name is correct, and the credentials are valid. " +
                        '28P01: password authentication failed for user "admin"',
                    details:
                        'Npgsql.NpgsqlException (0x80004005): 28P01: password authentication failed for user "admin"\n' +
                        "   at Npgsql.Internal.NpgsqlConnector.<Authenticate>d__0.MoveNext()\n" +
                        "   at Npgsql.Internal.NpgsqlConnector.<Open>d__1.MoveNext()\n" +
                        "   at Npgsql.NpgsqlConnection.<OpenAsync>d__2.MoveNext()",
                },
            ],
        }),
        ...defaultApiMocks.setup,
    ],
};

export const ConnectionError: Story = {
    parameters: { msw: mockHandlers(connectFailureHandlers) },
    render: () => <AppWizardAtStep initialStep="externalConnection" />,
    // A failure belongs to the connection it was made with: editing any part of that connection
    // drops it, and exactly one alert shows at a time.
    play: async ({ canvasElement }) => {
        const canvas = within(canvasElement);
        const findAlerts = () => canvas.queryAllByText(/could not connect to the source database/i);

        await userEvent.click(canvas.getByRole("button", { name: /test connection/i }));
        await waitFor(() => expect(findAlerts()).toHaveLength(1));

        await userEvent.click(canvas.getByRole("button", { name: /sql server/i }));
        await waitFor(() => expect(findAlerts()).toHaveLength(0));

        await userEvent.click(canvas.getByRole("button", { name: /test connection/i }));
        await waitFor(() => expect(findAlerts()).toHaveLength(1));

        // Back on the provider that failed first, the alert stays gone and nothing claims success.
        await userEvent.click(canvas.getByRole("button", { name: /postgresql/i }));
        await waitFor(() => expect(findAlerts()).toHaveLength(0));
        expect(canvas.getByRole("button", { name: /test connection/i })).toBeEnabled();
    },
};
