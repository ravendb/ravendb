import type { AppFormData } from "@/pages/setup/add-app-wizard/app-wizard-validation";

type ExternalConnection = AppFormData["externalConnection"];
/** The chosen source database. The form's provider field also allows "" while unselected. */
export type Provider = Exclude<ExternalConnection["provider"], "">;

export type SslMode = ExternalConnection["fields"]["ssl"];

export type ConnectionValues = {
    host: string;
    port: number | null;
    database: string;
    username: string;
    password: string;
    ssl: SslMode;
};

export type ParsedConnectionString = {
    values: ConnectionValues;
    droppedKeywords: string[];
    /** False when no keyword mapped to a connection value - the values are then all defaults. */
    hasRecognizedKeywords: boolean;
};

export const DEFAULT_PROVIDER: Provider = "Npgsql";

export const DEFAULT_PORT_BY_PROVIDER: Record<Provider, number> = {
    Npgsql: 5432,
    SqlClient: 1433,
    MySqlConnectorFactory: 3306,
    OracleClient: 1521,
};

/** Oracle puts the host, port and service into one Data Source value, so it has no keyword per detail. */
type KeywordProvider = Exclude<Provider, "OracleClient">;

const KEYWORDS_BY_PROVIDER: Record<
    KeywordProvider,
    { host: string; port: string | null; database: string; username: string; password: string }
> = {
    Npgsql: { host: "Host", port: "Port", database: "Database", username: "Username", password: "Password" },
    SqlClient: { host: "Server", port: null, database: "Database", username: "User ID", password: "Password" },
    MySqlConnectorFactory: {
        host: "Server",
        port: "Port",
        database: "Database",
        username: "User ID",
        password: "Password",
    },
};

const SSL_BY_PROVIDER: Record<KeywordProvider, { keyword: string; require: string; disable: string }> = {
    Npgsql: { keyword: "SSL Mode", require: "Require", disable: "Disable" },
    SqlClient: { keyword: "Encrypt", require: "True", disable: "False" },
    MySqlConnectorFactory: { keyword: "SslMode", require: "Required", disable: "None" },
};

export function buildConnectionString(provider: Provider | "", values: ConnectionValues): string {
    // No provider chosen yet - there is no dialect to build a string in.
    if (provider === "") {
        return "";
    }

    if (provider === "OracleClient") {
        return buildOracleConnectionString(values);
    }

    const keywords = KEYWORDS_BY_PROVIDER[provider];
    const host = values.host.trim();
    const hostValue = provider === "SqlClient" && values.port != null ? `${host},${values.port}` : host;
    const pairs: string[] = [];

    if (hostValue !== "") {
        pairs.push(`${keywords.host}=${escapeValue(hostValue)}`);
    }

    if (keywords.port && values.port != null) {
        pairs.push(`${keywords.port}=${values.port}`);
    }

    for (const [keyword, value] of [
        [keywords.database, values.database.trim()],
        [keywords.username, values.username.trim()],
        [keywords.password, values.password],
    ]) {
        if (value !== "") {
            pairs.push(`${keyword}=${escapeValue(value)}`);
        }
    }

    // Empty details produce an empty string - an SSL keyword alone is never a usable connection.
    if (pairs.length === 0) {
        return "";
    }

    if (values.ssl !== "default") {
        const ssl = SSL_BY_PROVIDER[provider];
        pairs.push(`${ssl.keyword}=${values.ssl === "require" ? ssl.require : ssl.disable}`);
    }

    return pairs.join(";");
}

function buildOracleConnectionString(values: ConnectionValues): string {
    const pairs: string[] = [];

    for (const [keyword, value] of [
        ["Data Source", buildOracleDataSource(values.host.trim(), values.port, values.database.trim())],
        ["User Id", values.username.trim()],
        ["Password", values.password],
    ]) {
        if (value !== "") {
            pairs.push(`${keyword}=${escapeOracleValue(value)}`);
        }
    }

    return pairs.join(";");
}

/**
 * ODP.NET rejects a single-quoted value (ORA-50007) and cannot escape a double quote inside a double-quoted
 * one. A value already in double quotes is an Oracle quoted name, such as the case-sensitive user "Scott",
 * and goes in as it is.
 */
function escapeOracleValue(value: string): string {
    return isDoubleQuoted(value) ? value : escapeValue(value, '"');
}

function isDoubleQuoted(value: string): boolean {
    return /^"[^"]+"$/.test(value);
}

/** Oracle's Easy Connect address: host[:port][/service]. */
function buildOracleDataSource(host: string, port: number | null, serviceName: string): string {
    if (host === "") {
        return "";
    }

    const addressHost = toOracleAddressHost(host);
    const address = port === null ? addressHost : `${addressHost}:${port}`;

    return serviceName === "" ? address : `${address}/${serviceName}`;
}

/** Easy Connect needs an IPv6 address in square brackets, or it reads the address's last part as the port. */
function toOracleAddressHost(host: string): string {
    return host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
}

export function resolveConnectionString(
    connection: Pick<ExternalConnection, "provider" | "mode" | "fields" | "connectionString">,
): string {
    return connection.mode === "raw"
        ? connection.connectionString.trim()
        : buildConnectionString(connection.provider, connection.fields);
}

function escapeValue(value: string, quote: "'" | '"' = "'"): string {
    if (value !== "" && !/[;'"=\r\n]/.test(value) && value === value.trim()) {
        return value;
    }

    return `${quote}${value.replaceAll(quote, quote + quote)}${quote}`;
}

const FIELD_BY_KEYWORD: Record<string, keyof ConnectionValues> = {
    host: "host",
    server: "host",
    "data source": "host",
    address: "host",
    addr: "host",
    "network address": "host",
    port: "port",
    database: "database",
    "initial catalog": "database",
    username: "username",
    "user name": "username",
    "user id": "username",
    user: "username",
    uid: "username",
    password: "password",
    pwd: "password",
    "ssl mode": "ssl",
    sslmode: "ssl",
    encrypt: "ssl",
};

// Only host[:port][/service], the forms the details build, with an IPv6 host in square brackets. Anything else,
// such as a TNS descriptor or a tcps:// address, stays in the raw editor.
const ORACLE_EASY_CONNECT_PATTERN =
    /^(?:\[(?<ipv6Host>[\w.%-]*:[\w.:%-]*)\]|(?<host>[\w.-]+))(?::(?<port>\d+))?(?:\/(?<service>[\w.$#-]+))?$/;

const DISABLE_SSL_VALUES = new Set(["disable", "disabled", "none", "false", "0", "no"]);

// "prefer"/"preferred" are what Npgsql/MySqlConnector do anyway when the keyword is absent.
const DEFAULT_SSL_VALUES = new Set(["prefer", "preferred"]);

function toSslMode(value: string): SslMode {
    const normalized = value.trim().toLowerCase();

    if (DISABLE_SSL_VALUES.has(normalized)) {
        return "disable";
    }

    if (DEFAULT_SSL_VALUES.has(normalized)) {
        return "default";
    }

    return "require";
}

export type ConnectionSeed = Pick<ExternalConnection, "mode" | "fields" | "connectionString">;

/**
 * Fills the connection inputs from a stored string. The details fields only when they build that exact
 * string and hold every required detail: the server keeps what it discovered and planned for that string
 * alone, and a connect with any other one drops it. A missing port, for example, would have to be typed in,
 * which changes the string.
 */
export function buildConnectionSeed(provider: Provider, connectionString: string): ConnectionSeed {
    const { values: fields } = parseConnectionString(provider, connectionString);

    if (connectionString === "") {
        return { mode: "fields", fields: { ...fields, port: DEFAULT_PORT_BY_PROVIDER[provider] }, connectionString };
    }

    const canShowInDetails = hasRequiredDetails(fields) && buildConnectionString(provider, fields) === connectionString;

    return { mode: canShowInDetails ? "fields" : "raw", fields, connectionString };
}

function hasRequiredDetails(values: ConnectionValues): boolean {
    return (
        values.host.trim() !== "" &&
        values.port !== null &&
        values.database.trim() !== "" &&
        values.username.trim() !== ""
    );
}

export function parseConnectionString(provider: Provider | "", connectionString: string): ParsedConnectionString {
    const values: ConnectionValues = {
        host: "",
        port: null,
        database: "",
        username: "",
        password: "",
        ssl: "default",
    };
    const droppedKeywords: string[] = [];
    let hasRecognizedKeywords = false;
    const readKeyword = provider === "OracleClient" ? readOracleKeyword : readStandardKeyword;

    for (const segment of splitSegments(connectionString)) {
        const separatorIndex = segment.indexOf("=");

        if (separatorIndex < 0) {
            droppedKeywords.push(segment);
            continue;
        }

        const keyword = segment.slice(0, separatorIndex).trim();
        const rawValue = segment.slice(separatorIndex + 1).trim();
        const readValues = readKeyword(keyword, unquote(rawValue), rawValue);

        if (!readValues) {
            droppedKeywords.push(keyword);
            continue;
        }

        Object.assign(values, readValues);
        hasRecognizedKeywords = true;
    }

    return { values, droppedKeywords, hasRecognizedKeywords };
}

function readStandardKeyword(keyword: string, value: string): Partial<ConnectionValues> | null {
    const field: keyof ConnectionValues | undefined = FIELD_BY_KEYWORD[keyword.toLowerCase()];

    switch (field) {
        case undefined:
            return null;
        case "port":
            return { port: parsePort(value) };
        case "ssl":
            return { ssl: toSslMode(value) };
        case "host": {
            // A host without a port keeps a port that an earlier Port keyword set.
            const { host, port } = splitHostAndPort(value);
            return port === null ? { host } : { host, port };
        }
        case "database":
            return { database: value };
        case "username":
            return { username: value };
        case "password":
            return { password: value };
    }
}

// ODP.NET has no keyword for the host, port or service: they are all inside the Data Source address. Double
// quotes around the user are part of its name: they make Oracle match it case-sensitively.
function readOracleKeyword(keyword: string, value: string, rawValue: string): Partial<ConnectionValues> | null {
    switch (keyword.toLowerCase()) {
        case "data source":
            return parseOracleDataSource(value);
        case "user id":
            return { username: isDoubleQuoted(rawValue) ? rawValue : value };
        case "password":
            return { password: value };
        default:
            return null;
    }
}

function parseOracleDataSource(value: string): Pick<ConnectionValues, "host" | "port" | "database"> | null {
    const groups = ORACLE_EASY_CONNECT_PATTERN.exec(value.trim())?.groups;

    // A bare name is as likely a TNS alias as a host.
    if (!groups || (groups.port === undefined && groups.service === undefined)) {
        return null;
    }

    return {
        host: groups.ipv6Host ?? groups.host,
        port: groups.port === undefined ? null : Number(groups.port),
        database: groups.service ?? "",
    };
}

function splitHostAndPort(value: string): { host: string; port: number | null } {
    const commaIndex = value.lastIndexOf(",");

    if (commaIndex < 0) {
        return { host: value, port: null };
    }

    const port = parsePort(value.slice(commaIndex + 1).trim());

    return port === null ? { host: value, port: null } : { host: value.slice(0, commaIndex).trim(), port };
}

function parsePort(value: string): number | null {
    return /^\d+$/.test(value) ? Number(value) : null;
}

function splitSegments(connectionString: string): string[] {
    const segments: string[] = [];
    let current = "";
    let quote: string | null = null;

    for (let i = 0; i < connectionString.length; i++) {
        const char = connectionString[i];

        if (quote !== null) {
            if (char === quote && connectionString[i + 1] === quote) {
                current += char + char;
                i++;
            } else {
                if (char === quote) {
                    quote = null;
                }
                current += char;
            }
        } else if (char === "'" || char === '"') {
            quote = char;
            current += char;
        } else if (char === ";") {
            segments.push(current);
            current = "";
        } else {
            current += char;
        }
    }

    segments.push(current);

    return segments.map((segment) => segment.trim()).filter(Boolean);
}

function unquote(value: string): string {
    const first = value[0];

    if ((first === "'" || first === '"') && value.length >= 2 && value.endsWith(first)) {
        return value.slice(1, -1).replaceAll(first + first, first);
    }

    return value;
}
