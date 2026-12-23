using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Markdig;
using Markdig.Syntax;
using Markdig.Syntax.Inlines;

namespace Route127.Documentation.Checks;

/// <summary>A link or image, with its line in the file. The first line is 1.</summary>
internal sealed record PageLink(int Line, string Url);

/// <summary>The links and the anchors of a Markdown file, as GitHub shows it.</summary>
/// <remarks>Write headings in Markdown. The anchor that GitHub gives an HTML heading, such as <c>&lt;h2&gt;</c>, is not known here.</remarks>
internal sealed partial class MarkdownPage
{
    private static readonly MarkdownPipeline Pipeline = new MarkdownPipelineBuilder()
        .UseYamlFrontMatter()
        .UsePipeTables()
        .UseAutoLinks()
        .UseFootnotes()
        .UsePreciseSourceLocation()
        .Build();

    private readonly List<PageLink> _links = [];
    private readonly HashSet<string> _anchors = new(StringComparer.Ordinal);

    private MarkdownPage()
    {
    }

    public IReadOnlyList<PageLink> Links => _links;

    public IReadOnlySet<string> Anchors => _anchors;

    public static MarkdownPage Parse(string markdown)
    {
        var page = new MarkdownPage();
        var headings = new Dictionary<string, int>(StringComparer.Ordinal);

        foreach (var item in Markdown.Parse(markdown, Pipeline).Descendants())
        {
            switch (item)
            {
                case HeadingBlock heading:
                    page._anchors.Add(CreateAnchor(GetText(heading.Inline), headings));
                    break;
                case LinkInline { Url: { } url } link:
                    page._links.Add(new PageLink(link.Line + 1, url));
                    break;
                case AutolinkInline { IsEmail: false } link:
                    page._links.Add(new PageLink(link.Line + 1, link.Url));
                    break;
                case HtmlInline html:
                    page.AddHtml(html.Tag, html.Line + 1);
                    break;
                case HtmlBlock html:
                    page.AddHtml(markdown.Substring(html.Span.Start, html.Span.Length), html.Line + 1);
                    break;
            }
        }

        return page;
    }

    /// <summary>
    /// Creates the anchor of a heading. A repeated heading gets the first free number, which skips a heading that already
    /// ends in that number. github-slugger, which Docusaurus uses, documents the same rules.
    /// </summary>
    private static string CreateAnchor(string text, Dictionary<string, int> headings)
    {
        var builder = new StringBuilder();
        foreach (var rune in text.EnumerateRunes())
        {
            if (rune.Value == ' ')
            {
                builder.Append('-');
            }
            else if (rune.Value == '-' || IsWordCharacter(rune))
            {
                builder.Append(Rune.ToLowerInvariant(rune));
            }
        }

        var name = builder.ToString();
        var anchor = name;
        while (headings.ContainsKey(anchor))
        {
            headings[name]++;
            anchor = string.Create(CultureInfo.InvariantCulture, $"{name}-{headings[name]}");
        }

        headings.Add(anchor, 0);
        return anchor;
    }

    private static bool IsWordCharacter(Rune rune) => Rune.IsLetter(rune) || Rune.GetUnicodeCategory(rune) is
        UnicodeCategory.NonSpacingMark or UnicodeCategory.SpacingCombiningMark or UnicodeCategory.EnclosingMark or
        UnicodeCategory.DecimalDigitNumber or UnicodeCategory.ConnectorPunctuation;

    /// <summary>Returns the text that a reader sees: without the markup, the URLs and the images.</summary>
    private static string GetText(Inline? inline) => inline switch
    {
        LinkInline { IsImage: true } => "",
        ContainerInline container => string.Concat(container.Select(GetText)),
        LiteralInline literal => literal.Content.ToString(),
        CodeInline code => code.Content,
        HtmlEntityInline entity => entity.Transcoded.ToString(),
        AutolinkInline link => link.Url,
        _ => "",
    };

    private void AddHtml(string html, int firstLine)
    {
        // Comments are not shown. Their line breaks stay, so that the lines of the links after them are right.
        html = HtmlComment().Replace(html, comment => new string('\n', comment.ValueSpan.Count('\n')));

        foreach (Match match in HtmlAttribute().Matches(html))
        {
            var value = match.Groups["value"].Value;
            if (match.Groups["name"].Value.ToUpperInvariant() is "ID" or "NAME")
            {
                // GitHub changes these to lower case.
                _anchors.Add(value.ToLowerInvariant());
            }
            else
            {
                _links.Add(new PageLink(firstLine + html.AsSpan(0, match.Index).Count('\n'), value));
            }
        }
    }

    [GeneratedRegex("""(?<=<[^<>]*\s)(?<name>href|src|id|name)\s*=\s*(?<quote>["'])(?<value>.*?)\k<quote>""", RegexOptions.IgnoreCase)]
    private static partial Regex HtmlAttribute();

    // "<!-->" and "<!--->" are complete comments, and a comment without an end hides the rest of its block.
    [GeneratedRegex(@"<!--(?:-?>|.*?(?:-->|\z))", RegexOptions.Singleline)]
    private static partial Regex HtmlComment();
}
