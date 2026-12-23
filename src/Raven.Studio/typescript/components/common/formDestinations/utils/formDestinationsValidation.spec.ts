import { azureSchema, googleCloudSchema } from "./formDestinationsValidation";
import { AzureDestination, GoogleCloudDestination } from "./formDestinationsTypes";

const enabledGoogleCloud: GoogleCloudDestination = {
    isEnabled: true,
    config: { isOverrideConfig: false, exec: null, arguments: null, timeoutInMs: null },
    bucketName: "company-backups",
    remoteFolderName: null,
    googleCredentialsJson: '{ "type": "service_account", "private_key": "key", "client_email": "a@b.com" }',
};

describe("googleCloudSchema bucket name length", () => {
    const isValidBucketName = (bucketName: string) => googleCloudSchema.isValid({ ...enabledGoogleCloud, bucketName });

    it("limits a name without dots to 3 to 63 characters", async () => {
        await expect(isValidBucketName("ab")).resolves.toBe(false);
        await expect(isValidBucketName("a".repeat(63))).resolves.toBe(true);
        await expect(isValidBucketName("a".repeat(64))).resolves.toBe(false);
    });

    it("limits each dot-separated part to 63 characters and the whole name to 222", async () => {
        const part = "a".repeat(63);

        await expect(isValidBucketName([part, part, part].join("."))).resolves.toBe(true);
        await expect(isValidBucketName([part, "a".repeat(64)].join("."))).resolves.toBe(false);
        await expect(isValidBucketName([part, part, part, part].join("."))).resolves.toBe(false);
    });
});

const enabledAzure: AzureDestination = {
    isEnabled: true,
    config: { isOverrideConfig: false, exec: null, arguments: null, timeoutInMs: null },
    storageContainer: "container",
    remoteFolderName: null,
    accountName: "account",
    authType: "accountKey",
    accountKey: null,
    sasToken: null,
};

const sasToken = "sv=2024-01-01&sig=abc";

describe("azureSchema credentials", () => {
    it("requires an account key when account key authentication is selected", async () => {
        await expect(azureSchema.isValid(enabledAzure)).resolves.toBe(false);
        await expect(azureSchema.isValid({ ...enabledAzure, accountKey: "key" })).resolves.toBe(true);
    });

    it("requires a SAS token when SAS token authentication is selected", async () => {
        const sasTokenAzure: AzureDestination = { ...enabledAzure, authType: "sasToken" };

        await expect(azureSchema.isValid(sasTokenAzure)).resolves.toBe(false);
        await expect(azureSchema.isValid({ ...sasTokenAzure, sasToken })).resolves.toBe(true);
    });

    it("ignores the credential that is not selected", async () => {
        await expect(azureSchema.isValid({ ...enabledAzure, accountKey: "key", sasToken })).resolves.toBe(true);
        await expect(
            azureSchema.isValid({ ...enabledAzure, authType: "sasToken", accountKey: "key", sasToken })
        ).resolves.toBe(true);
    });

    it("skips credential validation when the destination is disabled", async () => {
        await expect(azureSchema.isValid({ ...enabledAzure, isEnabled: false })).resolves.toBe(true);
    });

    it("skips credential validation when configuration is overridden by script", async () => {
        const overridden: AzureDestination = {
            ...enabledAzure,
            config: { isOverrideConfig: true, exec: "script.sh", arguments: "--arg", timeoutInMs: 1000 },
        };

        await expect(azureSchema.isValid(overridden)).resolves.toBe(true);
    });
});
