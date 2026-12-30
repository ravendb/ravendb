import { describe, expect, it } from "vitest";
import {
    resolveDefaultSchema,
    toStoredSchemaNames,
    toTypedSchemaNames,
} from "@/pages/setup/add-app-wizard/discover-utils";

describe("resolveDefaultSchema", () => {
    it("names each provider's default schema as the server resolves it", () => {
        expect(resolveDefaultSchema("Npgsql", "Host=h;Database=shop")).toBe("public");
        expect(resolveDefaultSchema("SqlClient", "Server=h;Database=shop")).toBe("dbo");
        expect(resolveDefaultSchema("MySqlConnectorFactory", "Server=h;Database=shop")).toBe("shop");
    });

    it("resolves Oracle to the login's own schema, in upper case unless the name is quoted", () => {
        expect(resolveDefaultSchema("OracleClient", "Data Source=h:1521/ORCLPDB1;User Id=c##raven_cdc")).toBe(
            "C##RAVEN_CDC",
        );
        expect(resolveDefaultSchema("OracleClient", `Data Source=h:1521/ORCLPDB1;User Id="MixedCase"`)).toBe(
            "MixedCase",
        );
        expect(resolveDefaultSchema("OracleClient", "Data Source=h:1521/ORCLPDB1")).toBe("");
    });
});

describe("toStoredSchemaNames", () => {
    it("writes Oracle schema names the way Oracle stores them", () => {
        expect(toStoredSchemaNames("OracleClient", ["hr", "HR", '"MixedCase"', "Sales"])).toEqual([
            "HR",
            "MixedCase",
            "SALES",
        ]);
    });

    it("keeps the other sources' schema names as typed", () => {
        expect(toStoredSchemaNames("Npgsql", ["Sales", "public"])).toEqual(["Sales", "public"]);
    });
});

describe("toTypedSchemaNames", () => {
    it("quotes an Oracle name that is not all upper case, so it keeps its case", () => {
        expect(toTypedSchemaNames("OracleClient", ["HR", "Hr", "sales"])).toEqual(["HR", '"Hr"', '"sales"']);
    });

    it("gives back the same stored names when they are saved again", () => {
        const stored = ["HR", "Hr", "sales", "MY_APP$1"];

        expect(toStoredSchemaNames("OracleClient", toTypedSchemaNames("OracleClient", stored))).toEqual(stored);
    });

    it("keeps the other sources' schema names as they are", () => {
        expect(toTypedSchemaNames("Npgsql", ["Sales", "public"])).toEqual(["Sales", "public"]);
    });
});
