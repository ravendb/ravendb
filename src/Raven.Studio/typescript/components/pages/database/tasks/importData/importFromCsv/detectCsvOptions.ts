import { escapeRegExp } from "lodash";
import {
    DELIMITER_OPTIONS,
    isCommentLine,
    QUOTE_OPTIONS,
    splitNonEmptyLines,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";

export interface DetectedCsvOptions {
    delimiter: string;
    quote: string;
    commentCharacter: string | null;
}

const COMMENT_CANDIDATES = ["#", "!", "%"];
const MAX_ANALYZED_LINES = 20;
const MIN_DELIMITER_CONSISTENCY = 0.5;

export function detectCsvOptions(sample: string): DetectedCsvOptions {
    const allLines = splitNonEmptyLines(sample);
    const commentCharacter = detectCommentCharacter(allLines.slice(0, MAX_ANALYZED_LINES));
    const lines = allLines
        .filter((line) => !commentCharacter || !isCommentLine(line, commentCharacter))
        .slice(0, MAX_ANALYZED_LINES);

    const quote = detectQuote(lines);
    const delimiter = detectDelimiter(lines, quote);

    return { delimiter, quote, commentCharacter };
}

function detectCommentCharacter(lines: string[]): string | null {
    const candidate = lines[0]?.trimStart()[0];
    if (!COMMENT_CANDIDATES.includes(candidate)) {
        return null;
    }

    const otherLines = lines.filter((line) => !isCommentLine(line, candidate));
    if (otherLines.length === 0) {
        return null;
    }

    const isFollowedByWhitespace = /^\s*\S\s/.test(lines[0]);
    if (isFollowedByWhitespace) {
        return candidate;
    }

    const quote = detectQuote(otherLines);
    const delimiter = detectDelimiter(otherLines, quote);
    const isShapedLikeHeader =
        countOutsideQuotes(lines[0], delimiter, quote) === countOutsideQuotes(otherLines[0], delimiter, quote);

    return isShapedLikeHeader ? null : candidate;
}

function detectQuote(lines: string[]): string {
    const scored = QUOTE_OPTIONS.map(({ value }) => ({ value, score: countQuotedFields(lines, value) }));
    const best = scored.reduce((a, b) => (b.score > a.score ? b : a));
    return best.score > 0 ? best.value : QUOTE_OPTIONS[0].value;
}

function countQuotedFields(lines: string[], quote: string): number {
    const separators = `[${DELIMITER_OPTIONS.map((x) => escapeRegExp(x.value)).join("")}]`;
    const q = escapeRegExp(quote);
    const closedField = new RegExp(`(?:^|${separators})${q}(?:[^${q}]|${q}${q})*${q}(?=$|${separators})`, "g");
    return lines.reduce((total, line) => total + (line.match(closedField)?.length ?? 0), 0);
}

function detectDelimiter(lines: string[], quote: string): string {
    const scored = DELIMITER_OPTIONS.map(({ value }, priority) => {
        const counts = lines.map((line) => countOutsideQuotes(line, value, quote));
        const headerCount = counts[0] ?? 0;
        const consistentLines = counts.filter((count) => count === headerCount).length;
        return { value, priority, headerCount, consistency: counts.length ? consistentLines / counts.length : 0 };
    }).filter((x) => x.headerCount > 0 && x.consistency >= MIN_DELIMITER_CONSISTENCY);

    if (scored.length === 0) {
        return DELIMITER_OPTIONS[0].value;
    }

    const isSpace = (value: string) => (value === " " ? 1 : 0);
    scored.sort(
        (a, b) =>
            b.consistency - a.consistency ||
            isSpace(a.value) - isSpace(b.value) ||
            b.headerCount - a.headerCount ||
            a.priority - b.priority
    );
    return scored[0].value;
}

function countOutsideQuotes(line: string, delimiter: string, quote: string): number {
    let count = 0;
    let isInsideQuotes = false;
    for (const char of line) {
        if (char === quote) {
            isInsideQuotes = !isInsideQuotes;
        } else if (char === delimiter && !isInsideQuotes) {
            count++;
        }
    }
    return count;
}
