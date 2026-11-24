import { findOverlaps } from "./timelineUtils";

function range(id: string, startInSeconds: number, endInSeconds: number) {
    return { id, start: new Date(startInSeconds * 1000), end: new Date(endInSeconds * 1000) };
}

describe("findOverlaps", () => {
    it("finds the time when items run together", () => {
        const long = range("long", 0, 3 * 3600);
        const short = range("short", 3600, 3601);

        expect(findOverlaps([long, short])).toEqual([{ start: short.start, end: short.end, items: [long, short] }]);
    });

    it("does not count items that only touch", () => {
        expect(findOverlaps([range("first", 0, 10), range("second", 10, 20)])).toEqual([]);
    });

    it("finds an item without duration that starts during another one", () => {
        const long = range("long", 0, 10);
        const instant = range("instant", 5, 5);

        expect(findOverlaps([long, instant])).toEqual([
            { start: instant.start, end: new Date(5001), items: [long, instant] },
        ]);
    });

    it("splits separate overlaps", () => {
        const a = range("a", 0, 10);
        const b = range("b", 5, 15);
        const c = range("c", 12, 20);

        expect(findOverlaps([a, b, c])).toEqual([
            { start: b.start, end: a.end, items: [a, b] },
            { start: c.start, end: b.end, items: [b, c] },
        ]);
    });
});
