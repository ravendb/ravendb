import {
    ConnectionStringKey,
    connectionStringKeys,
    DatabaseSettingKey,
    databaseSettingKeys,
    ImportOptionsFormData,
    OngoingTaskKey,
    ongoingTaskKeys,
} from "components/pages/database/tasks/importData/shared/importOptionsValidation";
import { createTranslator } from "common/i18n/i18n";

const t = createTranslator("importData");

type DatabaseRecordItemType = Raven.Client.Documents.Smuggler.DatabaseRecordItemType;
type ImportConfiguration = ImportOptionsFormData["configuration"];

export const databaseSettingTokens: Record<DatabaseSettingKey, DatabaseRecordItemType> = {
    settings: "Settings",
    conflictSolverConfig: "ConflictSolverConfig",
    client: "Client",
    revisions: "Revisions",
    refresh: "Refresh",
    expiration: "Expiration",
    documentsCompression: "DocumentsCompression",
    schemaValidation: "SchemaValidation",
    dataArchival: "DataArchival",
    timeSeries: "TimeSeries",
    sorters: "Sorters",
    analyzers: "Analyzers",
    postgreSqlIntegration: "PostgreSQLIntegration",
};

export const ongoingTaskTokens: Record<OngoingTaskKey, DatabaseRecordItemType> = {
    periodicBackups: "PeriodicBackups",
    externalReplications: "ExternalReplications",
    ravenEtls: "RavenEtls",
    sqlEtls: "SqlEtls",
    snowflakeEtls: "SnowflakeEtls",
    olapEtls: "OlapEtls",
    elasticSearchEtls: "ElasticSearchEtls",
    queueEtls: "QueueEtls",
    hubReplications: "HubPullReplications",
    sinkReplications: "SinkPullReplications",
    embeddingsGeneration: "EmbeddingsGenerations",
    genAi: "GenAiEtls",
    cdcSinks: "CdcSinks",
    aiAgents: "AiAgents",
    remoteAttachments: "RemoteAttachments",
};

export const connectionStringTokens: Record<ConnectionStringKey, DatabaseRecordItemType> = {
    ravenConnectionStrings: "RavenConnectionStrings",
    sqlConnectionStrings: "SqlConnectionStrings",
    snowflakeConnectionStrings: "SnowflakeConnectionStrings",
    olapConnectionStrings: "OlapConnectionStrings",
    elasticSearchConnectionStrings: "ElasticSearchConnectionStrings",
    queueConnectionStrings: "QueueConnectionStrings",
    aiConnectionStrings: "AiConnectionStrings",
};

function pushGroupTokens<TKey extends string>(
    keys: readonly TKey[],
    tokens: Record<TKey, DatabaseRecordItemType>,
    values: Partial<Record<TKey, boolean>>,
    includeAll: boolean,
    result: DatabaseRecordItemType[],
    excludedKeys: readonly TKey[]
) {
    keys.forEach((key) => {
        if (excludedKeys.includes(key)) {
            return;
        }
        if (includeAll || values[key]) {
            result.push(tokens[key]);
        }
    });
}

function getIsImportAllTasks(configuration: ImportConfiguration): boolean {
    return configuration.isIncludeConnectionStringsAndOngoingTasks && !configuration.isCustomizeOngoingTasks;
}

export function getDatabaseRecordTypes(
    formData: Pick<ImportOptionsFormData, "configuration">,
    restrictedSettingKeys: DatabaseSettingKey[] = [],
    restrictedOngoingTaskKeys: OngoingTaskKey[] = [],
    restrictedConnectionStringKeys: ConnectionStringKey[] = []
): DatabaseRecordItemType[] {
    const { configuration } = formData;

    const hasRestrictions =
        restrictedSettingKeys.length > 0 ||
        restrictedOngoingTaskKeys.length > 0 ||
        restrictedConnectionStringKeys.length > 0;

    // the import endpoint expands "None" to its default record types, which include the index history (RavenDB-19923)
    if (
        configuration.isImportAllSettings &&
        getIsImportAllTasks(configuration) &&
        !hasRestrictions &&
        configuration.isIncludeIndexHistory
    ) {
        return ["None"];
    }

    return getExplicitDatabaseRecordTypes(
        formData,
        restrictedSettingKeys,
        restrictedOngoingTaskKeys,
        restrictedConnectionStringKeys
    );
}

export function getExplicitDatabaseRecordTypes(
    formData: Pick<ImportOptionsFormData, "configuration">,
    restrictedSettingKeys: DatabaseSettingKey[] = [],
    restrictedOngoingTaskKeys: OngoingTaskKey[] = [],
    restrictedConnectionStringKeys: ConnectionStringKey[] = []
): DatabaseRecordItemType[] {
    const { configuration } = formData;
    const isImportAllTasks = getIsImportAllTasks(configuration);

    const result: DatabaseRecordItemType[] = [];

    pushGroupTokens(
        databaseSettingKeys,
        databaseSettingTokens,
        configuration.databaseSettings,
        configuration.isImportAllSettings,
        result,
        restrictedSettingKeys
    );

    if (configuration.isIncludeConnectionStringsAndOngoingTasks) {
        pushGroupTokens(
            ongoingTaskKeys,
            ongoingTaskTokens,
            configuration.ongoingTasks,
            isImportAllTasks,
            result,
            restrictedOngoingTaskKeys
        );
        pushGroupTokens(
            connectionStringKeys,
            connectionStringTokens,
            configuration.connectionStrings,
            isImportAllTasks,
            result,
            restrictedConnectionStringKeys
        );
    }

    // Studio has no toggles for these, so they follow the "import all" choices
    if (configuration.isImportAllSettings) {
        result.push("LockMode");
    }
    if (isImportAllTasks) {
        result.push("QueueSinks");
    }
    if (configuration.isIncludeIndexHistory) {
        result.push("IndexesHistory");
    }

    return result;
}

const taskConnectionStringDependencies: Partial<Record<OngoingTaskKey, ConnectionStringKey>> = {
    externalReplications: "ravenConnectionStrings",
    hubReplications: "ravenConnectionStrings",
    sinkReplications: "ravenConnectionStrings",
    ravenEtls: "ravenConnectionStrings",
    sqlEtls: "sqlConnectionStrings",
    snowflakeEtls: "snowflakeConnectionStrings",
    olapEtls: "olapConnectionStrings",
    elasticSearchEtls: "elasticSearchConnectionStrings",
    queueEtls: "queueConnectionStrings",
    cdcSinks: "queueConnectionStrings",
    genAi: "aiConnectionStrings",
    aiAgents: "aiConnectionStrings",
    embeddingsGeneration: "aiConnectionStrings",
};

export function getTasksMissingConnectionStrings(
    configuration: Pick<
        ImportConfiguration,
        "isIncludeConnectionStringsAndOngoingTasks" | "isCustomizeOngoingTasks" | "ongoingTasks" | "connectionStrings"
    >,
    restrictedOngoingTaskKeys: OngoingTaskKey[] = [],
    restrictedConnectionStringKeys: ConnectionStringKey[] = []
): OngoingTaskKey[] {
    if (!configuration.isIncludeConnectionStringsAndOngoingTasks || !configuration.isCustomizeOngoingTasks) {
        return [];
    }

    return ongoingTaskKeys.filter((taskKey) => {
        const connectionStringKey = taskConnectionStringDependencies[taskKey];
        return (
            connectionStringKey &&
            configuration.ongoingTasks[taskKey] &&
            !restrictedOngoingTaskKeys.includes(taskKey) &&
            !restrictedConnectionStringKeys.includes(connectionStringKey) &&
            !configuration.connectionStrings[connectionStringKey]
        );
    });
}

export function getItemsToWarnAbout(formData: Pick<ImportOptionsFormData, "documents">): string[] {
    const d = formData.documents;
    if (d.isIncludeDocuments) {
        return [];
    }
    const items: string[] = [];
    if (d.isIncludeCounters) {
        items.push(t("documents.itemsWithoutDocuments.counters"));
    }
    if (d.isIncludeTimeSeries) {
        items.push(t("documents.itemsWithoutDocuments.timeSeries"));
    }
    if (d.isIncludeRevisions) {
        items.push(t("documents.itemsWithoutDocuments.revisions"));
    }
    return items;
}

export function getDefaultImportOptions(isAdminAccessOrAbove: boolean): ImportOptionsFormData {
    return {
        documents: {
            isIncludeDocuments: true,
            isIncludeAttachments: true,
            isIncludeCounters: true,
            isIncludeRevisions: true,
            isIncludeTimeSeries: true,
            isIncludeTimeSeriesDeletedRanges: true,
            isIncludeArtificialDocuments: false,
            isIncludeArchivedDocuments: true,
            isIncludeExpiredDocuments: true,
            isIncludeConflicts: true,
            isIncludeCompareExchange: true,
            isIncludeLegacyAttachments: false,
            isIncludeDocumentsTombstones: true,
            isIncludeCompareExchangeTombstones: true,
            isIncludeSubscriptions: true,
        },
        configuration: {
            isIncludeIndexes: isAdminAccessOrAbove,
            isIncludeIndexHistory: isAdminAccessOrAbove,
            isRemoveAnalyzers: false,
            isIncludeIdentities: true,
            isIncludeConnectionStringsAndOngoingTasks: true,
            isCustomizeOngoingTasks: false,
            ongoingTasks: {
                periodicBackups: isAdminAccessOrAbove,
                externalReplications: isAdminAccessOrAbove,
                ravenEtls: isAdminAccessOrAbove,
                sqlEtls: isAdminAccessOrAbove,
                snowflakeEtls: isAdminAccessOrAbove,
                olapEtls: isAdminAccessOrAbove,
                elasticSearchEtls: isAdminAccessOrAbove,
                queueEtls: isAdminAccessOrAbove,
                hubReplications: true,
                sinkReplications: isAdminAccessOrAbove,
                embeddingsGeneration: isAdminAccessOrAbove,
                genAi: isAdminAccessOrAbove,
                cdcSinks: isAdminAccessOrAbove,
                aiAgents: isAdminAccessOrAbove,
                remoteAttachments: isAdminAccessOrAbove,
            },
            connectionStrings: {
                ravenConnectionStrings: isAdminAccessOrAbove,
                sqlConnectionStrings: isAdminAccessOrAbove,
                snowflakeConnectionStrings: isAdminAccessOrAbove,
                olapConnectionStrings: isAdminAccessOrAbove,
                elasticSearchConnectionStrings: isAdminAccessOrAbove,
                queueConnectionStrings: isAdminAccessOrAbove,
                aiConnectionStrings: isAdminAccessOrAbove,
            },
            isImportAllSettings: true,
            databaseSettings: {
                settings: true,
                conflictSolverConfig: true,
                client: isAdminAccessOrAbove,
                revisions: isAdminAccessOrAbove,
                refresh: true,
                expiration: isAdminAccessOrAbove,
                documentsCompression: true,
                schemaValidation: true,
                dataArchival: true,
                timeSeries: true,
                sorters: true,
                analyzers: true,
                postgreSqlIntegration: true,
            },
        },
        processing: {
            isUseTransformScript: false,
            transformScript: "",
        },
    };
}
