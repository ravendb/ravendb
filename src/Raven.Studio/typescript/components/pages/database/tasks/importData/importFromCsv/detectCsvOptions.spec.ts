import { detectCsvOptions } from "components/pages/database/tasks/importData/importFromCsv/detectCsvOptions";

const lines = (...rows: string[]) => rows.join("\n");

describe("detectCsvOptions", () => {
    it.each([
        ["comma", lines("Name,Price", '"Chef Anton\'s Seasoning, hot",22', "Chai,18"), ","],
        ["semicolon", lines("Name;Title", "Andrew;Vice President, Sales", "Nancy;Sales Representative"), ";"],
        ["tab", lines("Company\tFreight", "Hanari Carnes\t65.83", "Vins et alcools\t32.38"), "\t"],
        ["space", lines("City Country", '"New York" USA', '"Rio de Janeiro" Brazil'), " "],
    ])("detects the %s delimiter", (_, sample, delimiter) => {
        expect(detectCsvOptions(sample).delimiter).toBe(delimiter);
    });

    it("detects single quotes around fields that contain the delimiter", () => {
        const options = detectCsvOptions(lines("Name,Company", "'Smith, John','Acme, Inc.'", "'Doe, Jane','Globex'"));

        expect(options).toEqual({ delimiter: ",", quote: "'", commentCharacter: null });
    });

    it("detects a comment character and skips the comment lines", () => {
        const options = detectCsvOptions(
            lines("# exported; from the legacy ERP", "Name,Region", "# active", "Alfreds,Western Europe")
        );

        expect(options).toEqual({ delimiter: ",", quote: '"', commentCharacter: "#" });
    });

    it("detects a single comment line before the header", () => {
        expect(detectCsvOptions(lines("# exported", "Name,Region", "Alfreds,Western Europe")).commentCharacter).toBe(
            "#"
        );
    });

    it.each([
        ["#", lines("#,Name,Price", "1,Chai,18", "2,Chang,19")],
        ["%", lines("%Change,Name", "12.5,Chai", "-3.1,Chang")],
    ])("treats a header starting with %s as a column, not a comment", (_, sample) => {
        expect(detectCsvOptions(sample).commentCharacter).toBeNull();
    });

    it("ignores an apostrophe that only starts a value", () => {
        const options = detectCsvOptions(
            lines("City,Province", "'s-Hertogenbosch,North Brabant", "'s-Gravendeel,South Holland")
        );

        expect(options.quote).toBe('"');
    });

    it("does not treat a character that starts every line as a comment", () => {
        expect(detectCsvOptions(lines("#hex,name", "#ff0000,red", "#00ff00,green")).commentCharacter).toBeNull();
    });

    it("detects a comment line shaped like the header when a space follows the comment character", () => {
        const options = detectCsvOptions(lines("# exported, from ERP", "Name,Region", "Alfreds,Western Europe"));

        expect(options).toEqual({ delimiter: ",", quote: '"', commentCharacter: "#" });
    });

    it("does not pick the space delimiter from a comment line above a single column", () => {
        expect(detectCsvOptions(lines("# title", "Name", "Chai"))).toEqual({
            delimiter: ",",
            quote: '"',
            commentCharacter: "#",
        });
    });

    it("prefers the delimiter that splits into more fields on a tie", () => {
        expect(detectCsvOptions(lines("Name;Price;Stock,Total", "Chai;18;39,1", "Chang;19;17,2")).delimiter).toBe(";");
    });

    it("prefers a comma over spaces inside the values", () => {
        expect(detectCsvOptions(lines("First Name,Last Name", "John Smith,Jane Doe")).delimiter).toBe(",");
    });

    it("falls back to the defaults for a single column", () => {
        expect(detectCsvOptions(lines("Name", "Chai", "Chang"))).toEqual({
            delimiter: ",",
            quote: '"',
            commentCharacter: null,
        });
    });
});
