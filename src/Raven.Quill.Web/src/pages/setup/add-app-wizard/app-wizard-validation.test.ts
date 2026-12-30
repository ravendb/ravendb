import { createExternalConnectionSchema, tablesSchema } from "@/pages/setup/add-app-wizard/app-wizard-validation";
import { describe, expect, it } from "vitest";
import type { z } from "zod";

type FormTable = z.input<typeof tablesSchema>[number];

function rootTable(overrides: Partial<FormTable> = {}): FormTable {
    return {
        collectionName: "Customers",
        sourceTableSchema: "public",
        sourceTableName: "Customer",
        columns: [
            { column: "Id", name: "Id", type: "Default" },
            { column: "LanguageId", name: "LanguageId", type: "Default" },
        ],
        primaryKeyColumns: [{ value: "Id" }],
        patch: null,
        onDelete: null,
        disabled: false,
        embeddedTables: [],
        linkedTables: [],
        ...overrides,
    };
}

function linkedTable(propertyName: string) {
    return {
        sourceTableSchema: "public",
        sourceTableName: "Language",
        propertyName,
        joinColumns: [{ value: "LanguageId" }],
        linkedCollectionName: "Languages",
    };
}

function parseIssues(tables: FormTable[]) {
    const result = tablesSchema.safeParse(tables);

    return result.success ? [] : result.error.issues.map((issue) => ({ ...issue, path: issue.path.join(".") }));
}

describe("createExternalConnectionSchema", () => {
    const connection = {
        appName: "Shop",
        slug: "shop",
        mode: "fields" as const,
        fields: {
            host: "db",
            port: 1521,
            database: "",
            username: "C##RAVEN_CDC",
            password: "secret",
            ssl: "default" as const,
        },
        connectionString: "",
    };

    function fieldIssues(provider: "Npgsql" | "OracleClient") {
        const result = createExternalConnectionSchema().safeParse({ ...connection, provider });

        return result.success ? [] : result.error.issues.map((issue) => `${issue.path.join(".")}: ${issue.message}`);
    }

    it("asks Oracle for a service name instead of a database name", () => {
        expect(fieldIssues("OracleClient")).toEqual(["fields.database: Service name is required"]);
        expect(fieldIssues("Npgsql")).toEqual(["fields.database: Database name is required"]);
    });
});

describe("tablesSchema enabled tables", () => {
    it("rejects a mapping with every root table disabled", () => {
        const issues = parseIssues([rootTable({ disabled: true })]);

        expect(issues.map((issue) => issue.message)).toEqual(["At least one enabled table is required"]);
    });

    it("accepts a mapping as long as one root table is enabled", () => {
        const tables = [
            rootTable({ disabled: true }),
            rootTable({ collectionName: "Orders", sourceTableName: "Order" }),
        ];

        expect(parseIssues(tables)).toEqual([]);
    });
});

describe("tablesSchema collection names", () => {
    it("flags every root table sharing a collection name, naming the duplicate", () => {
        const issues = parseIssues([rootTable(), rootTable({ sourceTableName: "Order" })]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.collectionName", "1.collectionName"]);
        expect(issues[0].message).toContain('"Customers"');
    });

    it("accepts root tables with distinct collection names", () => {
        const tables = [rootTable(), rootTable({ collectionName: "Orders", sourceTableName: "Order" })];

        expect(parseIssues(tables)).toEqual([]);
    });
});

describe("tablesSchema property names", () => {
    it("accepts a link whose property name does not collide", () => {
        expect(parseIssues([rootTable({ linkedTables: [linkedTable("Language")] })])).toEqual([]);
    });

    it("rejects a link whose property name collides with a column mapping", () => {
        const issues = parseIssues([rootTable({ linkedTables: [linkedTable("LanguageId")] })]);

        expect(issues).toHaveLength(1);
        expect(issues[0].path).toBe("0.linkedTables.0.propertyName");
        expect(issues[0].message).toContain("already used");
    });

    it("compares property names case-insensitively, like the server", () => {
        const issues = parseIssues([rootTable({ linkedTables: [linkedTable("languageid")] })]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.linkedTables.0.propertyName"]);
    });

    it("compares trimmed property names, and reports the trimmed name", () => {
        const issues = parseIssues([rootTable({ linkedTables: [linkedTable("  LanguageId  ")] })]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.linkedTables.0.propertyName"]);
        expect(issues[0].message).toContain('"LanguageId"');
    });

    it("rejects a whitespace-only property name as missing", () => {
        const issues = parseIssues([rootTable({ linkedTables: [linkedTable("   ")] })]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.linkedTables.0.propertyName"]);
        expect(issues[0].message).toBe("Property name is required");
    });

    it("flags the second of two links that share a property name", () => {
        const issues = parseIssues([rootTable({ linkedTables: [linkedTable("Language"), linkedTable("Language")] })]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.linkedTables.1.propertyName"]);
    });

    it("flags a duplicate target property on the offending column", () => {
        const issues = parseIssues([
            rootTable({
                columns: [
                    { column: "Id", name: "Id", type: "Default" },
                    { column: "LanguageId", name: "Id", type: "Default" },
                ],
            }),
        ]);

        expect(issues.map((issue) => issue.path)).toEqual(["0.columns.1.name"]);
    });
});
