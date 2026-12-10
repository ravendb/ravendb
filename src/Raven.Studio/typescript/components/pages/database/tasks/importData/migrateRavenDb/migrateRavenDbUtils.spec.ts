import {
    RestrictedKeys,
    getDefaultMigrateFormData,
    hasAnyMigrateInclude,
    toMigrateDto,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbUtils";
import {
    SourceServerVersion,
    formatServerVersion,
    getUnsupportedDocumentToggles,
    getVersionRestrictions,
} from "components/pages/database/tasks/importData/migrateRavenDb/migrateVersionSupport";
import { MigrateRavenDbFormData } from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbValidation";
import {
    connectionStringKeys,
    databaseSettingKeys,
    documentToggleKeys,
    ongoingTaskKeys,
} from "components/pages/database/tasks/importData/shared/importOptionsValidation";

type MajorVersion = Raven.Server.Smuggler.Migration.MajorVersion;

function version(majorVersion: MajorVersion, buildVersion: number, fullVersion = ""): SourceServerVersion {
    return { majorVersion, buildVersion, productVersion: fullVersion, fullVersion };
}

const noRestrictions: RestrictedKeys = { settings: [], tasks: [], connectionStrings: [] };

function createFormData(): MigrateRavenDbFormData {
    const data = getDefaultMigrateFormData(true);
    data.server.serverUrl = "https://source:8080";
    data.server.databaseName = "Northwind";
    return data;
}

function createAllOffFormData(): MigrateRavenDbFormData {
    const data = createFormData();
    documentToggleKeys.forEach((key) => {
        data.documents[key] = false;
    });
    data.configuration.isIncludeIndexes = false;
    data.configuration.isIncludeIdentities = false;
    data.configuration.isIncludeConnectionStringsAndOngoingTasks = false;
    data.configuration.isImportAllSettings = false;
    databaseSettingKeys.forEach((key) => {
        data.configuration.databaseSettings[key] = false;
    });
    return data;
}

describe("formatServerVersion", () => {
    it("returns N/A for null", () => {
        expect(formatServerVersion(null)).toBe("N/A");
    });

    it("formats legacy versions with the build", () => {
        expect(formatServerVersion(version("V35", 35123))).toBe("3.5 (build: 35123)");
    });

    it("uses the full version for 4.x and above", () => {
        expect(formatServerVersion(version("V7", 70000, "7.1.3"))).toBe("7.1.3");
    });
});

describe("getUnsupportedDocumentToggles", () => {
    it("flags counters, time series and deleted ranges for 4.1", () => {
        expect(getUnsupportedDocumentToggles(version("V4", 41000))).toEqual([
            "isIncludeCounters",
            "isIncludeTimeSeries",
            "isIncludeTimeSeriesDeletedRanges",
        ]);
    });

    it("flags deleted ranges for 5.4 up to build 54133 and 6.0 up to build 60035", () => {
        expect(getUnsupportedDocumentToggles(version("V5", 54133))).toEqual(["isIncludeTimeSeriesDeletedRanges"]);
        expect(getUnsupportedDocumentToggles(version("V6", 60035))).toEqual(["isIncludeTimeSeriesDeletedRanges"]);
    });

    it("supports deleted ranges from 5.4.201 and 6.0.105", () => {
        expect(getUnsupportedDocumentToggles(version("V5", 54201))).toEqual([]);
        expect(getUnsupportedDocumentToggles(version("V6", 60105))).toEqual([]);
    });

    it("flags nothing for 7.1", () => {
        expect(getUnsupportedDocumentToggles(version("V7", 71000))).toEqual([]);
    });

    it("flags most toggles for 3.5", () => {
        expect(getUnsupportedDocumentToggles(version("V35", 35000)).sort()).toEqual(
            [
                "isIncludeAttachments",
                "isIncludeCounters",
                "isIncludeTimeSeries",
                "isIncludeTimeSeriesDeletedRanges",
                "isIncludeConflicts",
                "isIncludeCompareExchange",
                "isIncludeSubscriptions",
            ].sort()
        );
    });
});

describe("getVersionRestrictions", () => {
    const restrictedKeys = (restrictions: Partial<Record<string, unknown>> = {}) => Object.keys(restrictions).sort();

    it("marks the configuration items a 5.4.116 source cannot have", () => {
        const restrictions = getVersionRestrictions(version("V5", 54109, "5.4.116"));

        expect(restrictedKeys(restrictions.ongoingTasks)).toEqual(
            ["aiAgents", "cdcSinks", "embeddingsGeneration", "genAi", "remoteAttachments", "snowflakeEtls"].sort()
        );
        expect(restrictedKeys(restrictions.connectionStrings)).toEqual(
            ["aiConnectionStrings", "snowflakeConnectionStrings"].sort()
        );
        expect(restrictedKeys(restrictions.databaseSettings)).toEqual(["dataArchival", "schemaValidation"].sort());
    });

    it("checks the patch version", () => {
        expect(restrictedKeys(getVersionRestrictions(version("V5", 54100, "5.4.107")).databaseSettings)).toContain(
            "refresh"
        );
        expect(restrictedKeys(getVersionRestrictions(version("V7", 71001, "7.1.1")).ongoingTasks)).toContain(
            "aiAgents"
        );
        expect(restrictedKeys(getVersionRestrictions(version("V7", 71002, "7.1.2")).ongoingTasks)).not.toContain(
            "aiAgents"
        );
    });

    it("keeps patch-level items available when the patch is unknown", () => {
        const restrictions = getVersionRestrictions({ ...version("V7", 71000), productVersion: "7.1" });

        expect(restrictedKeys(restrictions.ongoingTasks)).toEqual(["cdcSinks", "remoteAttachments"]);
    });

    it("marks nothing for 7.2.5", () => {
        const restrictions = getVersionRestrictions(version("V7", 72005, "7.2.5-custom-72"));

        expect(restrictions.ongoingTasks).toEqual({});
        expect(restrictions.connectionStrings).toEqual({});
        expect(restrictions.databaseSettings).toEqual({});
    });

    it("leaves the configuration of a legacy source to the section that disables it", () => {
        expect(Object.keys(getVersionRestrictions(version("V35", 35000)))).toEqual(["documentToggles", "indexHistory"]);
    });
});

describe("toMigrateDto", () => {
    it("skips toggles the source does not support", () => {
        const dto = toMigrateDto(createFormData(), version("V5", 54000), noRestrictions);
        const types = dto.MigrationSettings.OperateOnTypes.split(",");

        expect(types).not.toContain("TimeSeriesDeletedRanges");
        expect(types).toContain("TimeSeries");
        expect(types).toContain("CounterGroups");
        expect(types).not.toContain("LegacyAttachments");
        expect(types).not.toContain("Tombstones");
    });

    it("uses legacy attachments and no database record for a legacy source", () => {
        const data = createFormData();
        data.documents.isIncludeLegacyAttachments = true;

        const dto = toMigrateDto(data, version("V35", 35000), noRestrictions);
        const types = dto.MigrationSettings.OperateOnTypes.split(",");

        expect(types).toContain("LegacyAttachments");
        expect(types).not.toContain("DatabaseRecord");
        expect(types).not.toContain("Identities");
        expect(dto.MigrationSettings.OperateOnDatabaseRecordTypes).toBe("None");
    });

    it("ignores skip certificate validation for http", () => {
        const data = createFormData();
        data.server.serverUrl = "http://source:8080";
        data.server.isSkipServerCertificateValidation = true;

        expect(toMigrateDto(data, version("V7", 71000), noRestrictions).SkipServerCertificateValidation).toBe(false);
    });

    it("sends credentials only for the chosen method", () => {
        const data = createFormData();
        data.server.authenticationMethod = "apiKey";
        data.server.apiKey = "key";
        data.server.userName = "user";

        const dto = toMigrateDto(data, version("V35", 35000), noRestrictions);

        expect(dto.ApiKey).toBe("key");
        expect(dto.UserName).toBeNull();
    });

    it("sends None and no transform script when RavenFS is imported", () => {
        const data = createFormData();
        data.server.isImportRavenFs = true;
        data.processing.isUseTransformScript = true;
        data.processing.transformScript = "this.Name = 1;";

        const dto = toMigrateDto(data, version("V35", 35000), noRestrictions);

        expect(dto.MigrationSettings.OperateOnTypes).toBe("None");
        expect(dto.MigrationSettings.ImportRavenFs).toBe(true);
        expect(dto.MigrationSettings.TransformScript).toBe("");
    });
});

describe("toMigrateDto database record types", () => {
    const recordTypes = (data: MigrateRavenDbFormData, sourceVersion: SourceServerVersion) =>
        toMigrateDto(data, sourceVersion, noRestrictions).MigrationSettings.OperateOnDatabaseRecordTypes.split(",");

    it("sends only the record types a 5.4.116 source knows", () => {
        const types = recordTypes(createFormData(), version("V5", 54109, "5.4.116"));

        expect(types).toEqual(
            expect.arrayContaining(["Settings", "Revisions", "Refresh", "QueueEtls", "PeriodicBackups", "LockMode"])
        );
        [
            "SchemaValidation",
            "DataArchival",
            "SnowflakeEtls",
            "GenAiEtls",
            "AiAgents",
            "CdcSinks",
            "QueueSinks",
        ].forEach((type) => expect(types).not.toContain(type));
    });

    it("sends an explicit list with index history when the source restricts nothing", () => {
        const data = createFormData();
        const sourceVersion = version("V7", 72005, "7.2.5");

        expect(recordTypes(data, sourceVersion)).not.toContain("IndexesHistory");

        data.configuration.isIncludeIndexHistory = true;
        expect(recordTypes(data, sourceVersion)).toEqual(
            expect.arrayContaining(["Settings", "PeriodicBackups", "RavenConnectionStrings", "IndexesHistory"])
        );
    });

    it("drops index history a source older than 5.4.101 cannot export and keeps the rest", () => {
        const data = createFormData();
        data.configuration.isIncludeIndexHistory = true;
        const sourceVersion = version("V5", 54100, "5.4.100");
        const restrictions = getVersionRestrictions(sourceVersion);
        const restrictedKeys: RestrictedKeys = {
            settings: databaseSettingKeys.filter((key) => restrictions.databaseSettings?.[key]),
            tasks: ongoingTaskKeys.filter((key) => restrictions.ongoingTasks?.[key]),
            connectionStrings: connectionStringKeys.filter((key) => restrictions.connectionStrings?.[key]),
        };

        const types = toMigrateDto(
            data,
            sourceVersion,
            restrictedKeys
        ).MigrationSettings.OperateOnDatabaseRecordTypes.split(",");

        expect(types).not.toContain("IndexesHistory");
        expect(types).toContain("Settings");
    });
});

describe("toMigrateDto defaults", () => {
    it("includes legacy attachments for a default form and a legacy source", () => {
        const dto = toMigrateDto(createFormData(), version("V35", 35000), noRestrictions);

        expect(dto.MigrationSettings.OperateOnTypes.split(",")).toContain("LegacyAttachments");
    });

    it("skips counters and time series for a 4.1 source", () => {
        const dto = toMigrateDto(createFormData(), version("V4", 41000), noRestrictions);
        const types = dto.MigrationSettings.OperateOnTypes.split(",");

        expect(types).not.toContain("CounterGroups");
        expect(types).not.toContain("TimeSeries");
        expect(types).toContain("Documents");
    });

    it("sends windows credentials only", () => {
        const data = createFormData();
        data.server.authenticationMethod = "windows";
        data.server.userName = "user";
        data.server.password = "pass";
        data.server.domain = "corp";
        data.server.apiKey = "key";

        const dto = toMigrateDto(data, version("V35", 35000), noRestrictions);

        expect([dto.UserName, dto.Password, dto.Domain, dto.ApiKey]).toEqual(["user", "pass", "corp", null]);
    });
});

describe("hasAnyMigrateInclude", () => {
    it("is false when everything is off", () => {
        expect(hasAnyMigrateInclude(createAllOffFormData(), version("V7", 71000), noRestrictions)).toBe(false);
    });

    it("is true when a supported toggle is on", () => {
        const data = createAllOffFormData();
        data.documents.isIncludeDocuments = true;

        expect(hasAnyMigrateInclude(data, version("V7", 71000), noRestrictions)).toBe(true);
    });

    it("is true when only the default database record is on", () => {
        const data = getDefaultMigrateFormData(true);
        documentToggleKeys.forEach((key) => {
            data.documents[key] = false;
        });
        data.configuration.isIncludeIndexes = false;
        data.configuration.isIncludeIdentities = false;

        expect(hasAnyMigrateInclude(data, version("V7", 71000), noRestrictions)).toBe(true);
    });

    it("ignores unsupported toggles", () => {
        const data = createAllOffFormData();
        data.documents.isIncludeTimeSeries = true;

        expect(hasAnyMigrateInclude(data, version("V4", 41000), noRestrictions)).toBe(false);
    });
});
