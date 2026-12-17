import { describe, expect, it } from "vitest";
import {
    buildConnectionSeed,
    buildConnectionString,
    parseConnectionString,
    resolveConnectionString,
    type ConnectionValues,
} from "@/pages/setup/add-app-wizard/connection-string";

function values(overrides: Partial<ConnectionValues> = {}): ConnectionValues {
    return {
        host: "localhost",
        port: 5432,
        database: "acme_shop",
        username: "admin",
        password: "secret",
        ssl: "disable",
        ...overrides,
    };
}

function oracleValues(overrides: Partial<ConnectionValues> = {}): ConnectionValues {
    return values({
        host: "db.example.com",
        port: 1521,
        database: "ORCLPDB1",
        username: "C##RAVEN_CDC",
        ssl: "default",
        ...overrides,
    });
}

function lines(...pairs: string[]): string {
    return pairs.map((pair) => `${pair};`).join("\n");
}

describe("buildConnectionString", () => {
    it("builds a single-line PostgreSQL connection string", () => {
        expect(buildConnectionString("Npgsql", values())).toBe(
            "Host=localhost;Port=5432;Database=acme_shop;Username=admin;Password=secret;SSL Mode=Disable",
        );
    });

    it("builds a MySQL connection string with the User ID keyword", () => {
        expect(buildConnectionString("MySqlConnectorFactory", values({ port: 3306 }))).toBe(
            "Server=localhost;Port=3306;Database=acme_shop;User ID=admin;Password=secret;SslMode=None",
        );
    });

    it("folds the SQL Server port into the server value", () => {
        expect(buildConnectionString("SqlClient", values({ port: 1433 }))).toBe(
            "Server=localhost,1433;Database=acme_shop;User ID=admin;Password=secret;Encrypt=False",
        );
    });

    it("asks for an encrypted transport with the keyword each provider expects", () => {
        expect(buildConnectionString("Npgsql", values({ ssl: "require" }))).toContain("SSL Mode=Require");
        expect(buildConnectionString("SqlClient", values({ ssl: "require" }))).toContain("Encrypt=True");
        expect(buildConnectionString("MySqlConnectorFactory", values({ ssl: "require" }))).toContain(
            "SslMode=Required",
        );
    });

    it("leaves the SSL choice to the driver by omitting the keyword", () => {
        expect(buildConnectionString("Npgsql", values({ ssl: "default" }))).toBe(
            "Host=localhost;Port=5432;Database=acme_shop;Username=admin;Password=secret",
        );
        expect(buildConnectionString("SqlClient", values({ ssl: "default" }))).not.toContain("Encrypt");
        expect(buildConnectionString("MySqlConnectorFactory", values({ ssl: "default" }))).not.toContain("SslMode");
    });

    it("omits the port and password when not provided", () => {
        expect(buildConnectionString("Npgsql", values({ port: null, password: "" }))).toBe(
            "Host=localhost;Database=acme_shop;Username=admin;SSL Mode=Disable",
        );
        expect(buildConnectionString("SqlClient", values({ port: null }))).toBe(
            "Server=localhost;Database=acme_shop;User ID=admin;Password=secret;Encrypt=False",
        );
    });

    it("returns an empty string when every field is empty", () => {
        const empty = values({ host: "", port: null, database: "", username: "", password: "" });

        expect(buildConnectionString("Npgsql", empty)).toBe("");
        expect(buildConnectionString("Npgsql", { ...empty, ssl: "require" })).toBe("");
    });

    it("quotes values containing separators or quotes", () => {
        expect(buildConnectionString("Npgsql", values({ password: "p;a='s" }))).toContain("Password='p;a=''s'");
    });

    it("quotes values with surrounding whitespace", () => {
        expect(buildConnectionString("Npgsql", values({ password: " secret " }))).toContain("Password=' secret '");
    });

    it("puts the Oracle host, port and service into one Easy Connect data source", () => {
        expect(buildConnectionString("OracleClient", oracleValues())).toBe(
            "Data Source=db.example.com:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret",
        );
    });

    it("leaves the SSL choice out of an Oracle connection string", () => {
        for (const ssl of ["default", "require", "disable"] as const) {
            expect(buildConnectionString("OracleClient", oracleValues({ ssl }))).toBe(
                "Data Source=db.example.com:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret",
            );
        }
    });

    it("quotes Oracle values with double quotes, because ODP.NET rejects single-quoted ones", () => {
        expect(buildConnectionString("OracleClient", oracleValues({ password: "Pa;ss'1=x" }))).toBe(
            `Data Source=db.example.com:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password="Pa;ss'1=x"`,
        );
    });

    it("puts an IPv6 Oracle host in square brackets, so Easy Connect can tell it from the port", () => {
        for (const host of ["fe80::1", "[fe80::1]"]) {
            expect(buildConnectionString("OracleClient", oracleValues({ host }))).toBe(
                "Data Source=[fe80::1]:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret",
            );
        }
    });

    it("omits the Oracle port and service when not provided", () => {
        expect(buildConnectionString("OracleClient", oracleValues({ port: null, database: "" }))).toBe(
            "Data Source=db.example.com;User Id=C##RAVEN_CDC;Password=secret",
        );
    });
});

describe("parseConnectionString", () => {
    it("parses a PostgreSQL connection string", () => {
        expect(
            parseConnectionString(
                "Npgsql",
                "Host=localhost;Port=5432;Database=acme_shop;Username=admin;Password=secret;SSL Mode=Disable",
            ),
        ).toEqual({ values: values(), droppedKeywords: [], hasRecognizedKeywords: true });
    });

    it("parses a connection string with one keyword per line", () => {
        expect(
            parseConnectionString(
                "Npgsql",
                lines(
                    "Host=localhost",
                    "Port=5432",
                    "Database=acme_shop",
                    "Username=admin",
                    "Password=secret",
                    "SSL Mode=Disable",
                ),
            ),
        ).toEqual({ values: values(), droppedKeywords: [], hasRecognizedKeywords: true });
    });

    it("parses keyword aliases case-insensitively", () => {
        expect(
            parseConnectionString(
                "MySqlConnectorFactory",
                "server=db.example.com;PORT=3306;Initial Catalog=shop;Uid=root;Pwd=secret;sslmode=none",
            ).values,
        ).toEqual(values({ host: "db.example.com", port: 3306, database: "shop", username: "root" }));
    });

    it("extracts the SQL Server port from the server value", () => {
        expect(
            parseConnectionString(
                "SqlClient",
                "Server=db.example.com,1433;Database=shop;User ID=sa;Password=secret;Encrypt=False",
            ).values,
        ).toEqual(values({ host: "db.example.com", port: 1433, database: "shop", username: "sa" }));
    });

    it("splits the host and port whichever provider's dialect wrote them", () => {
        const parsed = parseConnectionString(
            "SqlClient",
            "Server=localhost,5432;Database=acme_shop;User ID=admin;Password=secret;Encrypt=True",
        );

        expect(parsed.values).toEqual(values({ ssl: "require" }));
        expect(parsed.droppedKeywords).toEqual([]);
    });

    it("leaves a multi-host value alone", () => {
        expect(
            parseConnectionString("Npgsql", "Host=primary.example.com,replica.example.com;Database=shop").values,
        ).toMatchObject({ host: "primary.example.com,replica.example.com", port: null });
    });

    it("reads the SSL mode from each provider's keyword", () => {
        expect(parseConnectionString("Npgsql", "Host=h;SSL Mode=Require").values.ssl).toBe("require");
        expect(parseConnectionString("Npgsql", "Host=h;SSL Mode=Disable").values.ssl).toBe("disable");
        expect(parseConnectionString("SqlClient", "Server=h;Encrypt=True").values.ssl).toBe("require");
        expect(parseConnectionString("SqlClient", "Server=h;Encrypt=False").values.ssl).toBe("disable");
        expect(parseConnectionString("MySqlConnectorFactory", "Server=h;SslMode=Required").values.ssl).toBe("require");
        expect(parseConnectionString("MySqlConnectorFactory", "Server=h;SslMode=None").values.ssl).toBe("disable");
    });

    it("reads an opportunistic SSL value as the driver default", () => {
        expect(parseConnectionString("Npgsql", "Host=h;SSL Mode=Prefer").values.ssl).toBe("default");
        expect(parseConnectionString("MySqlConnectorFactory", "Server=h;SslMode=Preferred").values.ssl).toBe("default");
    });

    it("maps a missing SSL keyword to the driver default", () => {
        expect(parseConnectionString("Npgsql", "Host=h;Database=d;Username=u;Password=p").values.ssl).toBe("default");
    });

    it("keeps a SQL Server named instance intact when there is no port", () => {
        expect(
            parseConnectionString("SqlClient", "Server=host\\SQLEXPRESS;Database=shop;User ID=sa;Password=x").values
                .host,
        ).toBe("host\\SQLEXPRESS");
    });

    it("reports when nothing in the string maps to a connection value", () => {
        const parsed = parseConnectionString("Npgsql", "somevalue");

        expect(parsed.hasRecognizedKeywords).toBe(false);
        expect(parsed.droppedKeywords).toEqual(["somevalue"]);
        expect(parseConnectionString("Npgsql", "Application Name=quill").hasRecognizedKeywords).toBe(false);
        expect(parseConnectionString("Npgsql", "Host=h").hasRecognizedKeywords).toBe(true);
    });

    it("names the keywords no input represents", () => {
        expect(
            parseConnectionString(
                "SqlClient",
                "Server=localhost;Database=shop;User ID=sa;Password=x;TrustServerCertificate=True;Connect Timeout=30",
            ).droppedKeywords,
        ).toEqual(["TrustServerCertificate", "Connect Timeout"]);
    });

    it("drops nothing from a string the values fully express", () => {
        expect(
            parseConnectionString("Npgsql", "Host=h;Port=5432;Database=d;Username=u;Password=p;SSL Mode=Require")
                .droppedKeywords,
        ).toEqual([]);
    });

    it("unquotes values containing separators", () => {
        expect(
            parseConnectionString("Npgsql", "Host=localhost;Database=shop;Username=admin;Password='p;a=''s'").values
                .password,
        ).toBe("p;a='s");
    });

    it("round-trips through build for every provider", () => {
        for (const provider of ["Npgsql", "SqlClient", "MySqlConnectorFactory"] as const) {
            for (const ssl of ["default", "require", "disable"] as const) {
                const original = values({ password: "we;ird'pa=ss", ssl });

                expect(parseConnectionString(provider, buildConnectionString(provider, original))).toEqual({
                    values: original,
                    droppedKeywords: [],
                    hasRecognizedKeywords: true,
                });
            }
        }
    });
});

describe("parseConnectionString for Oracle", () => {
    it("reads the host, port and service from the Easy Connect data source", () => {
        expect(
            parseConnectionString(
                "OracleClient",
                "Data Source=db.example.com:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret",
            ),
        ).toEqual({ values: oracleValues(), droppedKeywords: [], hasRecognizedKeywords: true });
    });

    it("reads keywords case-insensitively and unquotes the password", () => {
        expect(
            parseConnectionString(
                "OracleClient",
                'DATA SOURCE=db.example.com:1521/ORCLPDB1;USER ID=C##RAVEN_CDC;password="secret"',
            ).values,
        ).toEqual(oracleValues());
    });

    it("keeps the double quotes of a case-sensitive user, which are part of its name", () => {
        const connectionString = 'Data Source=db.example.com:1521/ORCLPDB1;User Id="Scott";Password=secret';

        expect(parseConnectionString("OracleClient", connectionString).values.username).toBe('"Scott"');
        expect(buildConnectionString("OracleClient", oracleValues({ username: '"Scott"' }))).toBe(connectionString);
        expect(buildConnectionSeed("OracleClient", connectionString)).toMatchObject({ mode: "fields" });
    });

    it("drops a data source the details cannot show", () => {
        for (const dataSource of [
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=ORCLPDB1)))",
            "tcps://db.example.com:2484/ORCLPDB1",
            "//db.example.com:1521/ORCLPDB1",
            "db.example.com:1521/ORCLPDB1:dedicated/ORCL1",
            "db.example.com:1521/ORCLPDB1?connect_timeout=5",
            "[db.example.com]:1521/ORCLPDB1",
            "ORCL",
            "db?x=1",
        ]) {
            const parsed = parseConnectionString("OracleClient", `Data Source=${dataSource};User Id=scott`);

            expect(parsed.droppedKeywords).toEqual(["Data Source"]);
            expect(parsed.values).toMatchObject({ host: "", port: null, database: "", username: "scott" });
        }
    });

    it("reads a data source without its port or service, which the details also build", () => {
        expect(parseConnectionString("OracleClient", "Data Source=db.example.com/ORCLPDB1;User Id=scott")).toEqual({
            values: oracleValues({ port: null, username: "scott", password: "" }),
            droppedKeywords: [],
            hasRecognizedKeywords: true,
        });
        expect(parseConnectionString("OracleClient", "Data Source=db.example.com:1521").values).toMatchObject({
            host: "db.example.com",
            port: 1521,
            database: "",
        });
    });

    it("reads an IPv6 host without its square brackets, so the details build the same string again", () => {
        const connectionString = "Data Source=[fe80::1]:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret";

        expect(parseConnectionString("OracleClient", connectionString).values.host).toBe("fe80::1");
        expect(buildConnectionSeed("OracleClient", connectionString)).toMatchObject({
            mode: "fields",
            fields: { host: "fe80::1" },
        });
    });

    it("drops the other providers' keywords, which ODP.NET does not know", () => {
        expect(
            parseConnectionString("OracleClient", "Host=db;Port=1521;Database=ORCLPDB1;User Id=scott").droppedKeywords,
        ).toEqual(["Host", "Port", "Database"]);
    });

    it("round-trips through build", () => {
        const original = oracleValues({ password: "we;ird'pa=ss", ssl: "default" });

        expect(parseConnectionString("OracleClient", buildConnectionString("OracleClient", original))).toEqual({
            values: original,
            droppedKeywords: [],
            hasRecognizedKeywords: true,
        });
    });
});

describe("resolveConnectionString", () => {
    it("composes the fields while the fields editor is active", () => {
        expect(
            resolveConnectionString({
                provider: "Npgsql",
                mode: "fields",
                fields: values(),
                connectionString: "Host=ignored",
            }),
        ).toBe("Host=localhost;Port=5432;Database=acme_shop;Username=admin;Password=secret;SSL Mode=Disable");
    });

    it("uses the pasted string verbatim while the raw editor is active", () => {
        expect(
            resolveConnectionString({
                provider: "SqlClient",
                mode: "raw",
                fields: values(),
                connectionString: "  Server=host\\SQLEXPRESS;Integrated Security=true  ",
            }),
        ).toBe("Server=host\\SQLEXPRESS;Integrated Security=true");
    });
});

describe("buildConnectionSeed", () => {
    it("fills the details when they build the stored string again", () => {
        const connectionString = "Host=localhost;Port=5432;Database=demo_shop;Username=admin;Password=pass";

        expect(buildConnectionSeed("Npgsql", connectionString)).toEqual({
            mode: "fields",
            fields: values({ database: "demo_shop", password: "pass", ssl: "default" }),
            connectionString,
        });
    });

    it("keeps a string the details would build differently raw", () => {
        const connectionString = "Database=demo_shop;Host=localhost";

        expect(buildConnectionSeed("Npgsql", connectionString)).toMatchObject({ mode: "raw", connectionString });
    });

    it("keeps a string without a required detail raw, so filling it in cannot change the string", () => {
        const connectionString = "Host=localhost;Database=demo_shop;Username=admin;Password=pass";

        expect(buildConnectionSeed("Npgsql", connectionString)).toMatchObject({ mode: "raw", connectionString });
    });

    it("starts empty details at the provider's default port", () => {
        expect(buildConnectionSeed("SqlClient", "")).toMatchObject({ mode: "fields", fields: { port: 1433 } });
        expect(buildConnectionSeed("OracleClient", "")).toMatchObject({ mode: "fields", fields: { port: 1521 } });
    });

    it("fills the Oracle details only from a string they build again", () => {
        const connectionString = "Data Source=db.example.com:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret";

        expect(buildConnectionSeed("OracleClient", connectionString)).toEqual({
            mode: "fields",
            fields: oracleValues(),
            connectionString,
        });
        expect(
            buildConnectionSeed("OracleClient", "Data Source=//db.example.com:1521/ORCLPDB1;USER ID=C##RAVEN_CDC"),
        ).toMatchObject({ mode: "raw" });
    });

    it("keeps a valid Oracle string the details cannot hold raw", () => {
        for (const dataSource of ["db.example.com/ORCLPDB1", "ORCL"]) {
            const connectionString = `Data Source=${dataSource};User Id=C##RAVEN_CDC;Password=secret`;

            expect(buildConnectionSeed("OracleClient", connectionString)).toMatchObject({
                mode: "raw",
                connectionString,
            });
        }
    });
});
