require("knockout.validation");
import extensions = require("common/extensions");
import serverWideBackupEditModel = require("models/database/tasks/serverWide/serverWideBackupEditModel");

jest.mock("views/database/tasks/destinations/azureSettings.html", () => ({ default: "<div></div>" }));
jest.mock("views/database/tasks/destinations/ftpSettings.html", () => ({ default: "<div></div>" }));
jest.mock("views/database/tasks/destinations/glacierSettings.html", () => ({ default: "<div></div>" }));
jest.mock("views/database/tasks/destinations/googleCloudSettings.html", () => ({ default: "<div></div>" }));
jest.mock("views/database/tasks/destinations/s3Settings.html", () => ({ default: "<div></div>" }));
jest.mock("views/resources/setupEncryptionKey.html", () => ({ default: "<div></div>" }));

ko.DirtyFlag = require("external/dirtyFlag").DirtyFlag;
extensions.install();

type ServerWideBackupConfiguration = Raven.Client.ServerWide.Operations.Configuration.ServerWideBackupConfiguration;

const SERVER_LIMITS: periodicBackupServerLimitsResponse = {
    LocalRootPath: null,
    AllowedAwsRegions: null,
    AllowedDestinations: null,
    EnableUnencryptedBackupForEncryptedDatabase: false,
};

describe("serverWideBackupEditModel", () => {
    beforeEach(() => {
        const ajax: jest.SpyInstance = jest.spyOn($, "ajax");
        ajax.mockReturnValue($.Deferred());
    });

    afterEach(() => {
        jest.restoreAllMocks();
    });

    function createModel(maxReadOpsPerSecond?: number) {
        const emptyModel = serverWideBackupEditModel.empty(ko.observable<string>(null), SERVER_LIMITS, false, true);
        const dto: ServerWideBackupConfiguration = { ...emptyModel.toDto(), MaxReadOpsPerSecond: maxReadOpsPerSecond };

        return new serverWideBackupEditModel(ko.observable<string>(null), dto, SERVER_LIMITS, false, true);
    }

    it("keeps the saved max read operations per second", () => {
        const model = createModel(250);

        expect(model.isSetMaxReadOpsPerSecond()).toBeTrue();
        expect(model.toDto().MaxReadOpsPerSecond).toBe(250);
    });

    it("clears the limit when the toggle is turned off", () => {
        const model = createModel(250);

        model.isSetMaxReadOpsPerSecond(false);

        expect(model.serverWideDirtyFlag().isDirty()).toBeTrue();
        expect(model.toDto().MaxReadOpsPerSecond).toBeNull();
    });

    it.each([undefined, 0, -5, 1.5])("rejects %s as the limit only while the toggle is on", (value) => {
        const model = createModel();

        model.maxReadOpsPerSecond(value);
        expect(model.maxReadOpsPerSecond.isValid()).toBeTrue();

        model.isSetMaxReadOpsPerSecond(true);
        expect(model.maxReadOpsPerSecond.isValid()).toBeFalse();

        model.maxReadOpsPerSecond(500);
        expect(model.maxReadOpsPerSecond.isValid()).toBeTrue();
    });
});
