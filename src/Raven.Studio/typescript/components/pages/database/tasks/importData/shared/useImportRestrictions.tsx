import React, { createContext, ReactNode, useContext, useMemo } from "react";
import { useAppSelector } from "components/store";
import { licenseSelectors } from "components/common/shell/licenseSlice";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { accessManagerSelectors } from "components/common/shell/accessManagerSliceSelectors";
import {
    ConnectionStringKey,
    connectionStringKeys,
    DatabaseSettingKey,
    databaseSettingKeys,
    DocumentToggleKey,
    documentToggleKeys,
    OngoingTaskKey,
    ongoingTaskKeys,
} from "components/pages/database/tasks/importData/shared/importOptionsValidation";
import {
    connectionStringRules,
    databaseSettingRules,
    documentToggleRules,
    ImportRestriction,
    ongoingTaskRules,
    resolveRestriction,
} from "components/pages/database/tasks/importData/shared/importRestrictions";

export interface RestrictedImportItem extends ImportRestriction {
    key: string;
}

export interface ImportRestrictionOverrides {
    documentToggles?: Partial<Record<DocumentToggleKey, ImportRestriction>>;
    databaseSettings?: Partial<Record<DatabaseSettingKey, ImportRestriction>>;
    ongoingTasks?: Partial<Record<OngoingTaskKey, ImportRestriction>>;
    connectionStrings?: Partial<Record<ConnectionStringKey, ImportRestriction>>;
    indexHistory?: ImportRestriction;
}

// such items do not exist on the source, so they are shown as unavailable without changing what gets imported
export const isSourceVersionRestriction = (restriction: ImportRestriction | null) =>
    restriction?.reason === "sourceVersion";

function useComputeImportRestrictions(overrides?: ImportRestrictionOverrides) {
    const licenseStatus = useAppSelector(licenseSelectors.status);
    const isSharded = !!useAppSelector(databaseSelectors.activeDatabase)?.isSharded;
    const canHandleOperation = useAppSelector(accessManagerSelectors.getCanHandleOperation);

    return useMemo(() => {
        const context = { licenseStatus, isSharded, canHandleOperation };
        const recordContext = { ...context, isShardingChecked: false };

        const resolveAll = <TKey extends string>(
            keys: readonly TKey[],
            rules: Partial<Record<TKey, Parameters<typeof resolveRestriction>[0]>>,
            ctx: Parameters<typeof resolveRestriction>[1]
        ) => {
            const map = {} as Record<TKey, ImportRestriction | null>;
            keys.forEach((key) => {
                map[key] = resolveRestriction(rules[key], ctx);
            });
            return map;
        };

        const documentToggles = {
            ...resolveAll(documentToggleKeys, documentToggleRules, recordContext),
            ...overrides?.documentToggles,
        };
        const resolvedSettings = resolveAll(databaseSettingKeys, databaseSettingRules, recordContext);

        // the server strips PostgreSQLIntegration from sharded imports, so it alone gets the sharding check
        if (!resolvedSettings.postgreSqlIntegration) {
            resolvedSettings.postgreSqlIntegration = resolveRestriction(
                databaseSettingRules.postgreSqlIntegration,
                context
            );
        }

        const databaseSettings = { ...resolvedSettings, ...overrides?.databaseSettings };
        const ongoingTasks = {
            ...resolveAll(ongoingTaskKeys, ongoingTaskRules, context),
            ...overrides?.ongoingTasks,
        };
        const connectionStrings = {
            ...resolveAll(connectionStringKeys, connectionStringRules, recordContext),
            ...overrides?.connectionStrings,
        };

        const collect = (prefix: string, map: Record<string, ImportRestriction | null>): RestrictedImportItem[] =>
            Object.entries(map)
                .filter(([, restriction]) => restriction !== null && !isSourceVersionRestriction(restriction))
                .map(([key, restriction]) => ({ ...restriction, key: `${prefix}-${key}` }));

        const allRestrictedItems: RestrictedImportItem[] = [
            ...collect("setting", databaseSettings),
            ...collect("task", ongoingTasks),
            ...collect("connection-string", connectionStrings),
        ];

        const restrictedSettingKeys = databaseSettingKeys.filter((key) => databaseSettings[key]);
        const restrictedOngoingTaskKeys = ongoingTaskKeys.filter((key) => ongoingTasks[key]);
        const restrictedConnectionStringKeys = connectionStringKeys.filter((key) => connectionStrings[key]);
        const restrictedDocumentToggleKeys = documentToggleKeys.filter((key) => documentToggles[key]);

        return {
            documentToggles,
            databaseSettings,
            ongoingTasks,
            connectionStrings,
            indexHistory: overrides?.indexHistory ?? null,
            allRestrictedItems,
            restrictedSettingKeys,
            restrictedOngoingTaskKeys,
            restrictedConnectionStringKeys,
            restrictedDocumentToggleKeys,
        };
    }, [licenseStatus, isSharded, canHandleOperation, overrides]);
}

export type ImportRestrictions = ReturnType<typeof useComputeImportRestrictions>;

const ImportRestrictionsContext = createContext<ImportRestrictions | null>(null);

interface ImportRestrictionsProviderProps {
    children: ReactNode;
    overrides?: ImportRestrictionOverrides;
}

export function ImportRestrictionsProvider({ children, overrides }: ImportRestrictionsProviderProps) {
    const restrictions = useComputeImportRestrictions(overrides);
    return <ImportRestrictionsContext.Provider value={restrictions}>{children}</ImportRestrictionsContext.Provider>;
}

export function useImportRestrictions(): ImportRestrictions {
    const restrictions = useContext(ImportRestrictionsContext);
    if (!restrictions) {
        throw new Error("useImportRestrictions must be used within ImportRestrictionsProvider");
    }
    return restrictions;
}
