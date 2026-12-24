using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace Raven.Server.Documents.CdcSink;

internal enum OracleRedoLiteralKind
{
    /// <summary>A value the LOB reader does not rebuild, so a LOB set this way is read from the table.</summary>
    Other,
    Null,
    Empty,
    Text,
    Hex
}

/// <summary>
/// A value in LogMiner's SQL_REDO, such as <c>NULL</c>, <c>EMPTY_CLOB()</c>, <c>'text'</c> or <c>HEXTORAW('cafe')</c>.
/// For a function call <see cref="Text"/> is the first quoted argument, which holds the value in the session's NLS
/// format, as in <c>TO_DATE('2025-01-31 10:00:00', ...)</c>. For <c>UNISTR</c> it is the decoded characters.
/// </summary>
internal readonly record struct OracleRedoLiteral(OracleRedoLiteralKind Kind, string Text);

/// <summary>
/// Parses the parts of LogMiner's SQL_REDO that the LOB reader needs, from statements such as
/// <c>insert into "S"."T"("ID","BODY") values ('1',EMPTY_CLOB());</c>,
/// <c>update "S"."T" set "BODY" = 'text' where ...;</c>,
/// <c>select "BODY" into loc_c from "S"."T" where "ID" = '2' and "TITLE" = 't2' for update;</c>,
/// <c>buf_c := 'text'; dbms_lob.write(loc_c, 1022, 4031, buf_c);</c> and <c>dbms_lob.trim(loc_c, 8000);</c>.
/// </summary>
internal static class OracleRedoText
{
    public static List<(string Column, OracleRedoLiteral Literal)> InsertValues(string redo)
    {
        var result = new List<(string, OracleRedoLiteral)>();
        var scanner = new Scanner(redo);
        if (scanner.Seek("insert into ") == false || scanner.SkipTableName() == false || scanner.Accept("(") == false)
            return result;

        var columns = new List<string>();
        do
        {
            var column = scanner.Identifier();
            if (column == null)
                return result;
            columns.Add(column);
        } while (scanner.Accept(","));

        if (scanner.Accept(")") == false || scanner.Accept("values") == false || scanner.Accept("(") == false)
            return result;

        for (var i = 0; i < columns.Count; i++)
        {
            if (i > 0 && scanner.Accept(",") == false)
                break;
            result.Add((columns[i], scanner.Value()));
        }

        return result;
    }

    public static List<(string Column, OracleRedoLiteral Literal)> UpdateSets(string redo)
    {
        var result = new List<(string, OracleRedoLiteral)>();
        var scanner = new Scanner(redo);
        if (scanner.Seek("update ") == false || scanner.SkipTableName() == false || scanner.Accept("set") == false)
            return result;

        do
        {
            var column = scanner.Identifier();
            if (column == null || scanner.Accept("=") == false)
                break;
            result.Add((column, scanner.Value()));
        } while (scanner.Accept(","));

        return result;
    }

    /// <summary>
    /// The LOB column of a SEL_LOB_LOCATOR row and its WHERE conditions, mapping each column to the literal's text, or to
    /// null for IS NULL.
    /// </summary>
    public static (string Column, Dictionary<string, string> Where)? Locator(string redo)
    {
        var scanner = new Scanner(redo);
        if (scanner.Seek("select ") == false)
            return null;

        var column = scanner.Identifier();
        if (column == null || scanner.Seek(" where ") == false)
            return null;

        var where = new Dictionary<string, string>(StringComparer.Ordinal);
        do
        {
            var name = scanner.Identifier();
            if (name == null)
                break;
            if (scanner.Accept("IS NULL"))
                where[name] = null;
            else if (scanner.Accept("="))
                where[name] = scanner.Value() is { Kind: not OracleRedoLiteralKind.Null } literal ? literal.Text : null;
            else
                break;
        } while (scanner.Accept("and"));

        return (column, where);
    }

    /// <summary>
    /// The piece, 1-based offset and length of a LOB_WRITE row. SQL_REDO gives them in DBMS_LOB.WRITE's argument order,
    /// <c>dbms_lob.write(loc, length, offset, buf)</c>, so the length comes before the offset.
    /// </summary>
    public static (long Offset, long Length, OracleRedoLiteral Piece)? LobWrite(string redo)
    {
        var scanner = new Scanner(redo);
        if (scanner.Seek("buf_") == false || scanner.Seek(":=") == false)
            return null;

        var piece = scanner.Value();
        if (scanner.Seek("dbms_lob.write(") == false || scanner.Seek(",") == false || scanner.Number() is not { } length ||
            scanner.Accept(",") == false || scanner.Number() is not { } offset)
            return null;

        return (offset, length, piece);
    }

    public static long? LobTrim(string redo)
    {
        var scanner = new Scanner(redo);
        return scanner.Seek("dbms_lob.trim(") && scanner.Seek(",") ? scanner.Number() : null;
    }

    private sealed class Scanner(string text)
    {
        private int _i;

        /// <summary>Moves past the next occurrence of <paramref name="token"/>, wherever it is ahead.</summary>
        public bool Seek(string token)
        {
            var at = text.IndexOf(token, _i, StringComparison.Ordinal);
            if (at < 0)
                return false;
            _i = at + token.Length;
            return true;
        }

        /// <summary>Takes <paramref name="token"/> only when it comes next, after any spaces.</summary>
        public bool Accept(string token)
        {
            SkipSpaces();
            if (string.CompareOrdinal(text, _i, token, 0, token.Length) != 0)
                return false;
            _i += token.Length;
            return true;
        }

        public bool SkipTableName() => Identifier() != null && Accept(".") && Identifier() != null;

        public string Identifier()
        {
            SkipSpaces();
            if (_i >= text.Length || text[_i] != '"')
                return null;
            var end = text.IndexOf('"', _i + 1);
            if (end < 0)
                return null;
            var name = text.Substring(_i + 1, end - _i - 1);
            _i = end + 1;
            return name;
        }

        public long? Number()
        {
            SkipSpaces();
            var start = _i;
            while (_i < text.Length && char.IsAsciiDigit(text[_i]))
                _i++;
            return _i > start ? long.Parse(text.AsSpan(start, _i - start), NumberStyles.None, CultureInfo.InvariantCulture) : null;
        }

        public OracleRedoLiteral Value()
        {
            SkipSpaces();
            if (_i >= text.Length)
                return new OracleRedoLiteral(OracleRedoLiteralKind.Other, null);
            if (text[_i] == '\'')
                return Quoted() is { } quoted ? new OracleRedoLiteral(OracleRedoLiteralKind.Text, quoted) : new OracleRedoLiteral(OracleRedoLiteralKind.Other, null);

            // A word or a call, such as NULL, EMPTY_CLOB(), HEXTORAW('cafe') or TO_DATE('...', '...').
            var start = _i;
            while (_i < text.Length && (char.IsAsciiLetterOrDigit(text[_i]) || text[_i] is '_' or '.' or '-' or '+'))
                _i++;
            var word = text.Substring(start, _i - start);
            if (Accept("(") == false)
                return word == "NULL" ? new OracleRedoLiteral(OracleRedoLiteralKind.Null, null) : new OracleRedoLiteral(OracleRedoLiteralKind.Other, word);

            // Skip to the matching parenthesis and keep the first quoted argument as the value's text.
            string first = null;
            var depth = 1;
            while (_i < text.Length && depth > 0)
            {
                if (text[_i] == '\'')
                {
                    var quoted = Quoted();
                    first ??= quoted;
                    continue;
                }

                if (text[_i] == '(')
                    depth++;
                else if (text[_i] == ')')
                    depth--;
                _i++;
            }

            return word switch
            {
                "EMPTY_CLOB" or "EMPTY_BLOB" => new OracleRedoLiteral(OracleRedoLiteralKind.Empty, null),
                "HEXTORAW" when first != null => new OracleRedoLiteral(OracleRedoLiteralKind.Hex, first),
                // LogMiner writes an NVARCHAR2 or NCHAR value with non-ASCII characters as UNISTR('\05D0\05D1'). We
                // decode it to match MINE_VALUE's text, but the kind stays Other, so a LOB written this way is still
                // read from the table.
                "UNISTR" when first != null => new OracleRedoLiteral(OracleRedoLiteralKind.Other, DecodeUnistr(first)),
                _ => new OracleRedoLiteral(OracleRedoLiteralKind.Other, first)
            };
        }

        // In UNISTR's argument \XXXX is one UTF-16 code unit in hex and \\ is a backslash. Anything else stands for itself.
        private static string DecodeUnistr(string escaped)
        {
            if (escaped.Contains('\\') == false)
                return escaped;

            var sb = new StringBuilder(escaped.Length);
            for (var i = 0; i < escaped.Length; i++)
            {
                var c = escaped[i];
                if (c != '\\' || i + 1 >= escaped.Length)
                {
                    sb.Append(c);
                    continue;
                }

                if (escaped[i + 1] == '\\')
                {
                    sb.Append('\\');
                    i++;
                    continue;
                }

                if (i + 4 < escaped.Length &&
                    ushort.TryParse(escaped.AsSpan(i + 1, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var codeUnit))
                {
                    sb.Append((char)codeUnit);
                    i += 4;
                    continue;
                }

                sb.Append(c);
            }

            return sb.ToString();
        }

        // A quoted string, where '' stands for one quote.
        private string Quoted()
        {
            var sb = new StringBuilder();
            _i++;
            while (_i < text.Length)
            {
                var c = text[_i++];
                if (c != '\'')
                {
                    sb.Append(c);
                    continue;
                }

                if (_i < text.Length && text[_i] == '\'')
                {
                    sb.Append('\'');
                    _i++;
                    continue;
                }

                return sb.ToString();
            }

            return null;
        }

        private void SkipSpaces()
        {
            while (_i < text.Length && char.IsWhiteSpace(text[_i]))
                _i++;
        }
    }
}
