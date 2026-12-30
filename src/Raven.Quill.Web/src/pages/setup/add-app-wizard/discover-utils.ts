import type { DiscoverColumnResponse, DiscoverResponse, DiscoverTableResponse } from "@/api/generated/server-api";
import type { AppFormData } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import {
    DEFAULT_PROVIDER,
    parseConnectionString,
    type Provider,
    resolveConnectionString,
} from "@/pages/setup/add-app-wizard/connection-string";

export const MAX_SELECTED_TABLES = 10_000;

/** A discovered table can be used when discovery succeeded, the table is supported, and CDC
 * is either already enabled on it or the connecting user has permission to set CDC up. */
export function isTableSupported(discoverResult: DiscoverResponse | null, table: DiscoverTableResponse): boolean {
    return Boolean(
        discoverResult?.success &&
        !table.unsupportedReason &&
        (table.isCdcEnabled || discoverResult.hasPermissionToSetup),
    );
}

export function hasTableWarnings(table: DiscoverTableResponse): boolean {
    return table.warnings.length > 0;
}

export type WarningsFilter = "all" | "no-warnings" | "warnings";

export function matchesWarningsFilter(table: DiscoverTableResponse, filter: WarningsFilter): boolean {
    switch (filter) {
        case "all":
            return true;
        case "no-warnings":
            return !hasTableWarnings(table);
        case "warnings":
            return hasTableWarnings(table);
    }
}

export function matchesTableSearch(table: DiscoverTableResponse, search: string): boolean {
    return getTableLabel(table).toLowerCase().includes(search.toLowerCase());
}

/** A table without CDC enabled yet reports all columns as non-capturable; when the user has
 * permission to set CDC up, every discovered column of such a table is still eligible. */
export function isColumnSupported(
    discoverResult: DiscoverResponse | null,
    table: DiscoverTableResponse,
    column: DiscoverColumnResponse,
): boolean {
    return column.isCdcCapturable || Boolean(discoverResult?.hasPermissionToSetup && !table.isCdcEnabled);
}

// Mirrors the server's `CdcSinkSchemaDiscovery.ResolveDefaultSchema`
export function resolveDefaultSchema(provider: Provider, connectionString: string): string {
    switch (provider) {
        case "Npgsql":
            return "public";
        case "SqlClient":
            return "dbo";
        case "MySqlConnectorFactory":
            return parseConnectionString(provider, connectionString).values.database || "mysql";
        case "OracleClient":
            return toOracleSchemaName(parseConnectionString(provider, connectionString).values.username);
    }
}

/** Oracle stores an unquoted name in upper case, so `hr` is the HR schema; a quoted name keeps its case. */
function toOracleSchemaName(name: string): string {
    const trimmed = name.trim();

    if (trimmed.length > 1 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
        return trimmed.slice(1, -1);
    }

    return trimmed.toUpperCase();
}

/** The schema names as the source stores them, which is how discovery matches them. */
export function toStoredSchemaNames(provider: Provider | "", schemas: string[]): string[] {
    if (provider !== "OracleClient") {
        return schemas;
    }

    return [...new Set(schemas.map(toOracleSchemaName))];
}

/** Stored schema names written the way a user types them, so saving them again keeps the same names. */
export function toTypedSchemaNames(provider: Provider | "", schemas: string[]): string[] {
    if (provider !== "OracleClient") {
        return schemas;
    }

    return schemas.map((name) => (name === name.toUpperCase() ? name : `"${name}"`));
}

/** Without a schema list, Oracle discovers every schema the user can read; the other sources their default schema only. */
export function isDiscoveringEverySchemaByDefault(provider: Provider | ""): boolean {
    return provider === "OracleClient";
}

export function resolveConnectionDefaultSchema(connection: AppFormData["externalConnection"]): string {
    return resolveDefaultSchema(connection.provider || DEFAULT_PROVIDER, resolveConnectionString(connection));
}

export type SourceTableRef = { sourceTableSchema?: string | null; sourceTableName: string };

/** Stable identity for a discovered table ("schema.table"), used as the react-table row id and selection key. */
export function getTableKey(table: SourceTableRef): string {
    return `${table.sourceTableSchema ?? ""}.${table.sourceTableName}`;
}

export function getTableLabel(table: { sourceTableSchema?: string | null; sourceTableName?: string | null }): string {
    if (!table.sourceTableName) {
        return "";
    }

    return table.sourceTableSchema ? `${table.sourceTableSchema}.${table.sourceTableName}` : table.sourceTableName;
}
