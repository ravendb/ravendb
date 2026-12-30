using System.Text.RegularExpressions;
using Raven.Quill.Channels;

namespace Raven.Quill.WhatsApp;

/// Agents write Markdown, and WhatsApp has its own signs: https://faq.whatsapp.com/539178204879377
/// Lists, quotes, inline code and _italic_ are the same in both.
internal static partial class WhatsAppFormatting
{
    private const string CodeBlock = "```";

    internal static string FromMarkdown(string markdown)
    {
        var lines = markdown.Split('\n');
        var insideCodeBlock = false;
        for (var i = 0; i < lines.Length; i++)
        {
            if (insideCodeBlock)
            {
                insideCodeBlock = lines[i].Trim() != CodeBlock;
            }
            else if (CodeBlockStart().IsMatch(lines[i]))
            {
                // WhatsApp would show the language name as part of the code
                lines[i] = CodeBlock;
                insideCodeBlock = true;
            }
            else
            {
                lines[i] = ConvertLine(lines[i]);
            }
        }

        return string.Join('\n', lines);
    }

    /// Splits a converted text where the other channels do, but not inside code, bold, italic or strikethrough:
    /// a message that has only one of the two signs shows the sign itself.
    internal static IReadOnlyList<string> Split(string text, int limit)
    {
        var parts = new List<string>();
        while (text.Length > limit)
        {
            var cut = MessageSplitter.CutPoint(text, limit);
            if (FormattedAt(text, cut) is { } formatted)
            {
                if (formatted.Index == 0 && formatted.Length > limit)
                {
                    text = CutFormatted(text, limit, parts);
                    continue;
                }

                cut = formatted.Index > 0 ? formatted.Index : formatted.Length;
            }

            var part = text[..cut].TrimEnd();
            if (part.Length > 0)
                parts.Add(part);

            text = text[cut..].TrimStart();
        }

        if (text.Length > 0)
            parts.Add(text);

        return parts;
    }

    // The text starts with a formatted part that is longer than a message. We close it at the cut and open it again after it.
    private static string CutFormatted(string text, int limit, List<string> parts)
    {
        var isCodeBlock = text.StartsWith(CodeBlock, StringComparison.Ordinal);
        var sign = isCodeBlock ? CodeBlock : text[..1];
        var (open, close) = isCodeBlock ? (sign + '\n', '\n' + sign) : (sign, sign);

        // code is cut between its lines, unless one line is longer than a message
        var room = limit - close.Length;
        var cut = isCodeBlock ? text.LastIndexOf('\n', room) : MessageSplitter.CutPoint(text, room);
        if (cut <= sign.Length || string.IsNullOrWhiteSpace(text[sign.Length..cut]))
            cut = char.IsHighSurrogate(text[room - 1]) ? room - 1 : room;

        parts.Add(text[..cut].TrimEnd() + close);

        if (isCodeBlock == false)
            return open + text[cut..].TrimStart();

        // the spaces at the start of a line of code are part of it
        var rest = text[cut..].TrimStart('\n');
        return rest.StartsWith(CodeBlock, StringComparison.Ordinal) ? rest[CodeBlock.Length..].TrimStart() : open + rest;
    }

    private static Match? FormattedAt(string text, int position)
    {
        for (var match = Formatted().Match(text); match.Success && match.Index < position; match = match.NextMatch())
        {
            if (match.Index + match.Length > position)
                return match.Groups["address"].Success ? null : match;
        }

        return null;
    }

    private static string ConvertLine(string line)
    {
        var heading = Heading().Match(line);
        if (heading.Success)
            return Wrap(ConvertSigns(heading.Groups["text"].Value.TrimEnd(), insideBold: true), '*');

        return ConvertSigns(line, insideBold: false);
    }

    private static string ConvertSigns(string text, bool insideBold) =>
        Signs().Replace(text, match => ConvertSign(match, insideBold));

    private static string ConvertSign(Match match, bool insideBold)
    {
        var bold = match.Groups["bold"];
        if (bold.Success)
        {
            var text = ConvertSigns(bold.Value, insideBold: true);
            return insideBold ? text : Wrap(text, '*');
        }

        var boldItalic = match.Groups["boldItalic"];
        if (boldItalic.Success)
        {
            var text = Wrap(ConvertSigns(boldItalic.Value, insideBold: true), '_');
            return insideBold ? text : Wrap(text, '*');
        }

        var strike = match.Groups["strike"];
        if (strike.Success)
            return Wrap(ConvertSigns(strike.Value, insideBold), '~');

        var address = match.Groups["address"];
        if (address.Success)
        {
            var label = ConvertSigns(match.Groups["label"].Value, insideBold);
            return label == address.Value ? label : $"{label}: {address.Value}";
        }

        // inline code or a plain address
        return match.Value;
    }

    // WhatsApp makes a link of every address in the text, and a sign right after it could become part of the link
    private static string Wrap(string text, char sign) =>
        text.Contains("://") ? text : $"{sign}{text}{sign}";

    // What WhatsApp shows as formatted. Only a code block can have more than one line.
    [GeneratedRegex(
        """
          ```[\s\S]+?``` | `[^`\n]+`
        | (?<address>https?://\S+)
        | (?<![\w*]) \* (?![\s*]) [^*\n]+ (?<!\s) \* (?![\w*])
        | (?<!\w)    _  (?![\s_]) [^_\n]+ (?<!\s) _  (?!\w)
        | (?<![\w~]) ~  (?![\s~]) [^~\n]+ (?<!\s) ~  (?![\w~])
        """, RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex Formatted();

    [GeneratedRegex(@"^\s*```[^`]*$")]
    private static partial Regex CodeBlockStart();

    [GeneratedRegex(@"^\s{0,3}#{1,6}\s+(?<text>\S.*)$")]
    private static partial Regex Heading();

    // Code and plain addresses are matched so that the signs inside them stay as they are.
    // The text between two signs ends at the next sign, so a long line with many open signs stays fast.
    [GeneratedRegex(
        """
          ```[^`]+``` | `[^`]+`
        | !?\[ (?<label>[^\[\]]+) \] \( (mailto:|tel:|(?=https?://)) (?<address>([^()\s]|\([^()\s]*\))+) \)
        | https?://\S+
        | (?<!\*) \*\*\* (?![\s*]) (?<boldItalic>((?!\*\*\*).)+) (?<![\s*]) \*\*\* (?!\*)
        | (?<!\*) \*\*   (?![\s*]) (?<bold>((?!\*\*).)+)         (?<![\s*]) \*\*   (?!\*)
        | (?<!\w) __     (?![\s_]) (?<bold>((?!__).)+)           (?<![\s_]) __     (?!\w)
        | (?<!~)  ~~     (?![\s~]) (?<strike>((?!~~).)+)         (?<![\s~]) ~~     (?!~)
        """, RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex Signs();
}
