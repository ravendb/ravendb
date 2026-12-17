import { describe, expect, it } from "vitest";
import type { CdcSinkEmbeddedTableConfig, CdcSinkTableConfig } from "@/api/generated/server-api";
import { collectConfigSchemas, parseConfigFile, parseConfigTables } from "@/pages/setup/add-app-wizard/config-io";

function configFile(config: unknown) {
    return new File([JSON.stringify(config)], "Quill-app-config.json", { type: "application/json" });
}

function validConfig(overrides: Record<string, unknown> = {}) {
    return {
        provider: "Npgsql",
        connectionString: "Host=localhost;Database=northwind",
        tables: [{ collectionName: "Customers" }],
        ...overrides,
    };
}

function rootTable(collectionName: string): CdcSinkTableConfig {
    return {
        collectionName,
        sourceTableSchema: "public",
        sourceTableName: "customers",
        primaryKeyColumns: ["id"],
        columns: [{ column: "id", name: "Id", type: "Default" }],
        patch: null,
        onDelete: { patch: null, ignoreDeletes: false },
        disabled: false,
        embeddedTables: [],
        linkedTables: [],
    };
}

function embeddedTable(propertyName: string): CdcSinkEmbeddedTableConfig {
    return {
        sourceTableSchema: "public",
        sourceTableName: "orders",
        propertyName,
        columns: [{ column: "id", name: "Id", type: "Default" }],
        primaryKeyColumns: ["id"],
        joinColumns: ["customer_id"],
        type: "Array",
        patch: null,
        onDelete: { patch: null, ignoreDeletes: false },
        embeddedTables: [],
        linkedTables: [],
    };
}

describe("parseConfigFile provider", () => {
    it("names the accepted providers when the file uses the product's own wording", async () => {
        const error = await parseConfigFile(configFile(validConfig({ provider: "PostgreSQL" }))).catch(
            (e: Error) => e.message,
        );

        expect(error).toContain("Npgsql");
        expect(error).toContain("SqlClient");
        expect(error).toContain("MySqlConnectorFactory");
        expect(error).toContain("OracleClient");
        // the ADO factory names are unguessable from a UI that calls the same thing PostgreSQL
        expect(error).toContain("PostgreSQL");
    });

    it("names the accepted providers when the key is missing entirely", async () => {
        const error = await parseConfigFile(
            configFile({ connectionString: "Host=localhost", tables: [{ collectionName: "Customers" }] }),
        ).catch((e: Error) => e.message);

        expect(error).toContain("Npgsql");
    });
});

describe("collectConfigSchemas", () => {
    it("names each schema the config uses", () => {
        const tables = [rootTable("Customers"), { ...rootTable("Orders"), sourceTableSchema: "sales" }];

        expect(collectConfigSchemas("Npgsql", tables)).toEqual(["public", "sales"]);
    });

    it("leaves Oracle to read every schema, as it did when the app was made", () => {
        expect(collectConfigSchemas("OracleClient", [{ ...rootTable("Employees"), sourceTableSchema: "HR" }])).toEqual(
            [],
        );
    });
});

describe("parseConfigFile Oracle", () => {
    it("accepts an Oracle configuration under the provider name the wizard exports", async () => {
        const connectionString = "Data Source=localhost:1521/ORCLPDB1;User Id=C##RAVEN_CDC;Password=secret";
        const config = await parseConfigFile(configFile(validConfig({ provider: "OracleClient", connectionString })));

        expect(config).toMatchObject({ provider: "OracleClient", connectionString });
    });
});

describe("parseConfigFile connection string", () => {
    it("reports a missing connection string in the wizard's own words", async () => {
        const error = await parseConfigFile(
            configFile({ provider: "Npgsql", tables: [{ collectionName: "Customers" }] }),
        ).catch((e: Error) => e.message);

        expect(error).toBe("The configuration is missing a connection string.");
    });

    it("reports an empty connection string the same way", async () => {
        const error = await parseConfigFile(configFile(validConfig({ connectionString: "   " }))).catch(
            (e: Error) => e.message,
        );

        expect(error).toBe("The configuration is missing a connection string.");
    });
});

describe("parseConfigTables", () => {
    it("reports what the mapping schema objected to, not that something is wrong somewhere", () => {
        const duplicated = [rootTable("Customers"), rootTable("Customers")];

        expect(() => parseConfigTables(duplicated)).toThrowError(/Customers/);
    });

    it("names the table and field a structural error points at", () => {
        const broken = [
            rootTable("Orders"),
            { ...rootTable("Customers"), sourceTableName: undefined },
        ] as unknown as CdcSinkTableConfig[];

        expect(() => parseConfigTables(broken)).toThrowError(/^table "Customers"\.sourceTableName: /);
    });

    it("names the table and field an enum error points at", () => {
        const broken = [
            { ...rootTable("Customers"), columns: [{ column: "id", name: "Id", type: "Bogus" }] },
        ] as unknown as CdcSinkTableConfig[];

        expect(() => parseConfigTables(broken)).toThrowError(/^table "Customers"\.columns\[1\]\.type: /);
    });

    it("falls back to the row number when the broken table has no collection name", () => {
        const broken = [{ ...rootTable("Customers"), collectionName: undefined }] as unknown as CdcSinkTableConfig[];

        expect(() => parseConfigTables(broken)).toThrowError(/^table "#1"\.collectionName: /);
    });

    it("names the table and field a schema message points at", () => {
        const broken = [{ ...rootTable("Customers"), sourceTableName: "" }];

        expect(() => parseConfigTables(broken)).toThrowError(
            'table "Customers".sourceTableName: Source table name is required',
        );
    });

    it("names the embedded table and field a schema message points at", () => {
        const broken = [
            { ...rootTable("Customers"), embeddedTables: [{ ...embeddedTable("Orders"), sourceTableName: "" }] },
        ];

        expect(() => parseConfigTables(broken)).toThrowError(
            'table "Customers".embeddedTables[1].sourceTableName: Source table name is required',
        );
    });

    it("names the embedded table list entry an empty key points at", () => {
        const broken = [
            { ...rootTable("Customers"), embeddedTables: [{ ...embeddedTable("Orders"), primaryKeyColumns: [""] }] },
        ];

        expect(() => parseConfigTables(broken)).toThrowError(
            'table "Customers".embeddedTables[1].primaryKeyColumns[1]: Value is required',
        );
    });

    it("accepts a mapping the wizard would accept", () => {
        expect(parseConfigTables([rootTable("Customers")])).toHaveLength(1);
    });
});
