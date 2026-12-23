import {
    connectionStringKeys,
    databaseSettingKeys,
    DocumentToggleKey,
    documentToggleKeys,
    ongoingTaskKeys,
} from "components/pages/database/tasks/importData/shared/importOptionsValidation";
import { ImportRestriction } from "components/pages/database/tasks/importData/shared/importRestrictions";
import { ImportRestrictionOverrides } from "components/pages/database/tasks/importData/shared/useImportRestrictions";
import {
    connectionStringTokens,
    databaseSettingTokens,
    ongoingTaskTokens,
} from "components/pages/database/tasks/importData/shared/importOptionsUtils";
import { AuthenticationMethod } from "components/pages/database/tasks/importData/migrateRavenDb/migrateRavenDbValidation";
import { createTranslator } from "common/i18n/i18n";

const t = createTranslator("importData");

type MajorVersion = Raven.Server.Smuggler.Migration.MajorVersion;
type DatabaseRecordItemType = Raven.Client.Documents.Smuggler.DatabaseRecordItemType;
type ReleaseVersion = readonly [major: number, minor: number, patch: number];

// the first release whose smuggler exports each record item, the rest exist since 4.0
const RECORD_ITEM_MIN_VERSIONS: Partial<Record<DatabaseRecordItemType, ReleaseVersion>> = {
    Sorters: [4, 2, 0],
    SinkPullReplications: [4, 2, 0],
    HubPullReplications: [4, 2, 0],
    TimeSeries: [5, 0, 0],
    DocumentsCompression: [5, 0, 0],
    Analyzers: [5, 2, 0],
    OlapConnectionStrings: [5, 2, 0],
    OlapEtls: [5, 2, 0],
    ElasticSearchConnectionStrings: [5, 3, 0],
    ElasticSearchEtls: [5, 3, 0],
    PostgreSQLIntegration: [5, 3, 0],
    QueueConnectionStrings: [5, 4, 0],
    QueueEtls: [5, 4, 0],
    Refresh: [5, 4, 108],
    DataArchival: [6, 0, 0],
    SnowflakeConnectionStrings: [7, 0, 0],
    SnowflakeEtls: [7, 0, 0],
    EmbeddingsGenerations: [7, 0, 1],
    AiConnectionStrings: [7, 0, 1],
    GenAiEtls: [7, 1, 0],
    AiAgents: [7, 1, 2],
    RemoteAttachments: [7, 2, 0],
    SchemaValidation: [7, 2, 0],
    CdcSinks: [7, 2, 5],
    LockMode: [5, 2, 0],
    IndexesHistory: [5, 4, 101],
    QueueSinks: [6, 0, 0],
};

export interface SourceServerVersion {
    majorVersion: MajorVersion;
    buildVersion: number;
    productVersion: string;
    fullVersion: string;
}

const NEVER_MIGRATED_TOGGLES = [
    "isIncludeArtificialDocuments",
    "isIncludeArchivedDocuments",
    "isIncludeExpiredDocuments",
    "isIncludeDocumentsTombstones",
    "isIncludeCompareExchangeTombstones",
] as const satisfies readonly DocumentToggleKey[];

export type MigrateDocumentToggleKey = Exclude<DocumentToggleKey, (typeof NEVER_MIGRATED_TOGGLES)[number]>;

const LEGACY_UNSUPPORTED_TOGGLES: readonly MigrateDocumentToggleKey[] = [
    "isIncludeAttachments",
    "isIncludeCounters",
    "isIncludeTimeSeries",
    "isIncludeTimeSeriesDeletedRanges",
    "isIncludeConflicts",
    "isIncludeCompareExchange",
    "isIncludeSubscriptions",
];

const NEVER_MIGRATED_TOGGLE_SET = new Set<DocumentToggleKey>(NEVER_MIGRATED_TOGGLES);

const MIGRATE_DOCUMENT_TOGGLES = documentToggleKeys.filter(
    (key): key is MigrateDocumentToggleKey => !NEVER_MIGRATED_TOGGLE_SET.has(key)
);

export function isLegacyVersion(version: SourceServerVersion): boolean {
    return version.majorVersion === "V30" || version.majorVersion === "V35";
}

function isBuildAtLeast(version: SourceServerVersion, major: number, minor: number): boolean {
    if (isLegacyVersion(version)) {
        return false;
    }
    const { buildVersion } = version;
    return buildVersion >= major * 10000 + minor * 1000 || (buildVersion >= major * 10 + minor && buildVersion <= 99);
}

// mirrors the Importer on the server: deleted ranges came with 5.4.201 and 6.0.105
function hasTimeSeriesDeletedRanges(buildVersion: number): boolean {
    const isUnsupported =
        (buildVersion >= 40_000 && buildVersion <= 54_133) ||
        (buildVersion >= 60_000 && buildVersion <= 60_035) ||
        (buildVersion >= 40 && buildVersion < 54);
    return !isUnsupported;
}

export function getUnsupportedDocumentToggles(version: SourceServerVersion): MigrateDocumentToggleKey[] {
    if (isLegacyVersion(version)) {
        return [...LEGACY_UNSUPPORTED_TOGGLES];
    }

    const unsupported: MigrateDocumentToggleKey[] = [];
    if (!isBuildAtLeast(version, 4, 2)) {
        unsupported.push("isIncludeCounters");
    }
    if (!isBuildAtLeast(version, 5, 0)) {
        unsupported.push("isIncludeTimeSeries");
    }
    if (!hasTimeSeriesDeletedRanges(version.buildVersion)) {
        unsupported.push("isIncludeTimeSeriesDeletedRanges");
    }
    return unsupported;
}

export function getMigratableDocumentToggles(version: SourceServerVersion): MigrateDocumentToggleKey[] {
    const unsupported = getUnsupportedDocumentToggles(version);
    return MIGRATE_DOCUMENT_TOGGLES.filter(
        (key) => !unsupported.includes(key) && (key !== "isIncludeLegacyAttachments" || isLegacyVersion(version))
    );
}

export function formatServerVersion(version: SourceServerVersion | null): string {
    if (!version || version.majorVersion === "Unknown") {
        return t("migrate.versionNotAvailable");
    }
    switch (version.majorVersion) {
        case "V2":
            return t("migrate.legacyVersion", { version: "2.x", build: version.buildVersion });
        case "V30":
            return t("migrate.legacyVersion", { version: "3.0", build: version.buildVersion });
        case "V35":
            return t("migrate.legacyVersion", { version: "3.5", build: version.buildVersion });
        default:
            return version.fullVersion || version.productVersion;
    }
}

export function getUnsupportedVersionReason(version: SourceServerVersion): string {
    return t("migrate.unsupportedByVersion", { version: formatServerVersion(version) });
}

export function getVisibleDocumentToggles(version: SourceServerVersion | null): MigrateDocumentToggleKey[] {
    const isLegacy = !!version && isLegacyVersion(version);
    return MIGRATE_DOCUMENT_TOGGLES.filter((key) => key !== "isIncludeLegacyAttachments" || isLegacy);
}

function parseReleaseVersion({ fullVersion, productVersion }: SourceServerVersion): number[] {
    const match = /^(\d+)\.(\d+)(?:\.(\d+))?/.exec(fullVersion || productVersion);
    return match
        ? match
              .slice(1)
              .filter((part) => part != null)
              .map(Number)
        : [];
}

// an unknown patch counts as the latest one, so a feature is never hidden by mistake
function isReleaseAtLeast(release: number[], minVersion: ReleaseVersion): boolean {
    for (let i = 0; i < minVersion.length; i++) {
        if (release[i] == null) {
            return true;
        }
        if (release[i] !== minVersion[i]) {
            return release[i] > minVersion[i];
        }
    }
    return true;
}

// an older source fails the whole export on a record item type it does not know
export function isRecordItemSupported(version: SourceServerVersion, recordItemType: DatabaseRecordItemType): boolean {
    const minVersion = RECORD_ITEM_MIN_VERSIONS[recordItemType];
    return !minVersion || isReleaseAtLeast(parseReleaseVersion(version), minVersion);
}

function getUnsupportedRecordKeys<TKey extends string>(
    keys: readonly TKey[],
    tokens: Record<TKey, DatabaseRecordItemType>,
    release: number[]
): TKey[] {
    return keys.filter((key) => {
        const minVersion = RECORD_ITEM_MIN_VERSIONS[tokens[key]];
        return minVersion && !isReleaseAtLeast(release, minVersion);
    });
}

export function getVersionRestrictions(version: SourceServerVersion | null): ImportRestrictionOverrides {
    if (!version) {
        return {};
    }
    const restriction = {
        reason: "sourceVersion",
        label: t("migrate.sourceServerVersion"),
        icon: "server",
        tooltip: getUnsupportedVersionReason(version),
    } satisfies ImportRestriction;
    const restrict = <TKey extends string>(keys: TKey[]) => {
        const restrictions: Partial<Record<TKey, ImportRestriction>> = {};
        keys.forEach((key) => {
            restrictions[key] = restriction;
        });
        return restrictions;
    };

    const documentToggles = restrict(getUnsupportedDocumentToggles(version));
    if (isLegacyVersion(version)) {
        return { documentToggles, indexHistory: restriction };
    }

    const release = parseReleaseVersion(version);
    return {
        documentToggles,
        indexHistory: isRecordItemSupported(version, "IndexesHistory") ? undefined : restriction,
        databaseSettings: restrict(getUnsupportedRecordKeys(databaseSettingKeys, databaseSettingTokens, release)),
        ongoingTasks: restrict(getUnsupportedRecordKeys(ongoingTaskKeys, ongoingTaskTokens, release)),
        connectionStrings: restrict(getUnsupportedRecordKeys(connectionStringKeys, connectionStringTokens, release)),
    };
}

export function getEffectiveAuthenticationMethod(
    authenticationMethod: AuthenticationMethod,
    version: SourceServerVersion | null
): AuthenticationMethod {
    return version && isLegacyVersion(version) ? authenticationMethod : "none";
}
