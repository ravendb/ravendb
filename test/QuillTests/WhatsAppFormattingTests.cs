using FastTests;
using Raven.Quill.WhatsApp;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class WhatsAppFormattingTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("**bold** and __also bold__", "*bold* and *also bold*")]
    [InlineData("- **Price:** 10", "- *Price:* 10")]
    [InlineData("***both***", "*_both_*")]
    [InlineData("~~gone~~", "~gone~")]
    [InlineData("**a ~~b~~ __c__**", "*a ~b~ c*")]
    [InlineData("**שלום** עולם", "*שלום* עולם")]
    public void Bold_and_strikethrough_get_whatsapps_signs(string markdown, string expected) =>
        AssertConverted(markdown, expected);

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("# Title", "*Title*")]
    [InlineData("### Sub heading  ", "*Sub heading*")]
    [InlineData("## **Title**", "*Title*")]
    [InlineData("## Step 1: **Install**", "*Step 1: Install*")]
    [InlineData("# Title\r\ntext", "*Title*\ntext")]
    public void A_heading_becomes_a_bold_line(string markdown, string expected) =>
        AssertConverted(markdown, expected);

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("see [our site](https://example.org/a) today", "see our site: https://example.org/a today")]
    [InlineData("[https://example.org](https://example.org)", "https://example.org")]
    [InlineData("[wiki](https://example.org/A_(b)).", "wiki: https://example.org/A_(b).")]
    [InlineData("![photo](https://example.org/a.png)", "photo: https://example.org/a.png")]
    [InlineData("[**Order**](https://example.org)", "*Order*: https://example.org")]
    [InlineData("[write to us](mailto:help@example.org)", "write to us: help@example.org")]
    [InlineData("[call us](tel:+48123456789)", "call us: +48123456789")]
    public void A_link_shows_its_text_and_its_address(string markdown, string expected) =>
        AssertConverted(markdown, expected);

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("**[Order here](https://example.org/o)**", "Order here: https://example.org/o")]
    [InlineData("## See https://example.org/o", "See https://example.org/o")]
    [InlineData("https://example.org/a__b__c?x=**1**", "https://example.org/a__b__c?x=**1**")]
    [InlineData("[a](https://example.org/__b__)", "a: https://example.org/__b__")]
    public void An_address_never_gets_a_sign_inside_it_or_right_after_it(string markdown, string expected) =>
        AssertConverted(markdown, expected);

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("```python\na = x**2 + y**2\n# note\n```\n**b**", "```\na = x**2 + y**2\n# note\n```\n*b*")]
    [InlineData("  ```\n  **a**\n  ```\n**b**", "```\n  **a**\n  ```\n*b*")]
    [InlineData("```**a**```\n**b**", "```**a**```\n*b*")]
    [InlineData("use `**a**` and **b**", "use `**a**` and *b*")]
    [InlineData("```\n**never closed**", "```\n**never closed**")]
    public void Code_is_not_changed_except_for_the_language_name(string markdown, string expected) =>
        AssertConverted(markdown, expected);

    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("")]
    [InlineData("Plain text, 5 * 3 ** 2 and snake__case__name.")]
    [InlineData("*WhatsApp bold*, _italic_, ~gone~")]
    [InlineData("* a\n- b\n1. c\n> d")]
    [InlineData("#1 in sales, #hashtag")]
    [InlineData("a[0](x) and [a](/relative)")]
    [InlineData("**never closed")]
    [InlineData("***\n****\n__\n~~~~")]
    public void Everything_else_stays_as_it_is(string text) => AssertConverted(text, text);

    [RavenTheory(RavenTestCategory.Quill)]
    // moved whole to the next message
    [InlineData("One. Two *bold. text* end", 16, "One. Two|*bold. text* end")]
    [InlineData("One. Two *_both. signs_* end", 18, "One. Two|*_both. signs_*|end")]
    [InlineData("One. Two _it. alic_ end", 16, "One. Two|_it. alic_ end")]
    [InlineData("One. Two ~go. ne~ end", 16, "One. Two|~go. ne~ end")]
    [InlineData("One. Two `a.b.c.d.e` end", 16, "One. Two|`a.b.c.d.e` end")]
    [InlineData("One. Two\n```\na.b\nc.d\n```\nend", 22, "One. Two|```\na.b\nc.d\n```\nend")]
    [InlineData("*Hi. All* and a long line", 12, "*Hi. All*|and a long l|ine")]
    // longer than a message
    [InlineData("*One two. Three four. Five six*", 14, "*One two.*|*Three four.*|*Five six*")]
    [InlineData("```\nif a:\n    b.c()\n    d.e()\n```\nend", 23, "```\nif a:\n    b.c()\n```|```\n    d.e()\n```\nend")]
    [InlineData("```\naaaaaaaaaaaaaaaaaaaa\n```", 16, "```\naaaaaaaa\n```|```\naaaaaaaa\n```|```\naaaa\n```")]
    [InlineData("```\naaaa\nbbbb\n\n\n\n```\nend", 17, "```\naaaa\nbbbb\n```|end")]
    // not formatting, so it is cut like on the other channels
    [InlineData("2 * 3. And 4 * 5", 12, "2 * 3.|And 4 * 5")]
    [InlineData("```\nnever. closed", 12, "```\nnever.|closed")]
    [InlineData("Short *text*", 12, "Short *text*")]
    public void A_long_text_is_not_cut_inside_formatting(string text, int limit, string expected) =>
        Assert.Equal(expected.Split('|'), WhatsAppFormatting.Split(text, limit));

    [RavenFact(RavenTestCategory.Quill)]
    public void A_split_text_loses_nothing_and_every_message_closes_what_it_opens()
    {
        var random = new Random(517);
        string[] pieces =
        [
            "Hello there. ", "*bold. text* ", "_it. alic_ ", "~gone!~ ", "`co.de()` ", "\n", "5 * 3 ", "😀", "snake_case_name ",
            "```\nif a:\n    b.c()\n```\n", "```\n" + new string('x', 70) + "\n```\n", "*" + new string('y', 70) + "* ",
        ];

        for (var run = 0; run < 2000; run++)
        {
            var text = string.Concat(Enumerable.Range(0, random.Next(1, 40)).Select(_ => pieces[random.Next(pieces.Length)]));
            var limit = random.Next(20, 60);

            var parts = WhatsAppFormatting.Split(text, limit);

            Assert.Equal(WithoutSigns(text), WithoutSigns(string.Concat(parts)));
            foreach (var part in parts)
            {
                Assert.InRange(part.Length, 1, limit);
                Assert.True((part.Split("```").Length - 1) % 2 == 0, part);
                Assert.False(char.IsHighSurrogate(part[^1]) || char.IsLowSurrogate(part[0]), part);
                var signs = part.Replace("5 * 3", "").Replace("snake_case_name", "").Replace("5 *", "").Replace("* 3", "");
                foreach (var sign in "*~`")
                    Assert.True(signs.Count(c => c == sign) % 2 == 0, $"limit {limit}, text:\n{text}\npart:\n{part}");
            }
        }

        static string WithoutSigns(string text) =>
            string.Concat(text.Where(c => char.IsWhiteSpace(c) == false && c is not ('*' or '_' or '~' or '`')));
    }

    private static void AssertConverted(string markdown, string expected) =>
        Assert.Equal(expected, WhatsAppFormatting.FromMarkdown(markdown));
}
