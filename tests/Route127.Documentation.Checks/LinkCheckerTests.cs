namespace Route127.Documentation.Checks;

public class LinkCheckerTests
{
    private const string Main = "https://github.com/thomhurst/Route127/blob/main";

    [Test]
    [Arguments("guide.md")]
    [Arguments("./guide.md#set-up")]
    [Arguments("../docs/guide.md?plain=1#set-up")]
    [Arguments("/docs/guide.md#set-up")]
    [Arguments("#start")]
    [Arguments("#")]
    [Arguments("../src")]
    [Arguments("../src/")]
    [Arguments("../src#library")]
    [Arguments("..")]
    [Arguments("../src/a%20b.cs#L3")]
    [Arguments(Main + "/docs/guide.md#set-up")]
    [Arguments(Main + "/src")]
    [Arguments("https://github.com/thomhurst/Route127/tree/main/src")]
    [Arguments("https://github.com/thomhurst/Route127/tree/main")]
    [Arguments("https://github.com/thomhurst/Route127/blob/v1.0.0/missing.md")]
    [Arguments("https://github.com/thomhurst/Route127/blob/maintenance/missing.md")]
    [Arguments("https://example.com/missing.md#missing")]
    [Arguments("mailto:someone@example.com")]
    public async Task Accepts(string url) => await Assert.That(Check($"[link]({url})")).IsEmpty();

    [Test]
    [Arguments("missing.md", "docs/missing.md does not exist, or is not added to Git")]
    [Arguments("Guide.md", "docs/Guide.md does not exist, or is not added to Git")]
    [Arguments("guide.md#missing", "docs/guide.md has no heading with this anchor")]
    [Arguments("guide.md#Set-up", "docs/guide.md has no heading with this anchor")]
    [Arguments("#missing", "docs/page.md has no heading with this anchor")]
    [Arguments("../src#missing", "src/README.md has no heading with this anchor")]
    [Arguments("../docs#start", "docs/README.md does not exist, or is not added to Git")]
    [Arguments("../../other", "it leaves the repository")]
    [Arguments(Main + "/docs/missing.md", "docs/missing.md does not exist, or is not added to Git")]
    [Arguments(Main + "/docs/guide.md#missing", "docs/guide.md has no heading with this anchor")]
    [Arguments("https://github.com/thomhurst/Route127/tree/main/missing", "missing does not exist, or is not added to Git")]
    public async Task Reports(string url, string problem) =>
        await Assert.That(Check($"[link]({url})")).IsEquivalentTo([$"docs/page.md:3: {url} ({problem})"]);

    [Test]
    [Arguments("text\n[a\nb](missing.md)", 4)]
    [Arguments("| a |\n|---|\n| [b](missing.md) |", 5)]
    [Arguments("- a\n\n  > [b](missing.md)", 5)]
    [Arguments("![image](missing.md)", 3)]
    [Arguments("[a][b]\n\n[b]: missing.md", 3)]
    [Arguments("<p>\n  <img alt=\"a\"\n    src=\"missing.md\">\n</p>", 5)]
    [Arguments("text <a href='missing.md'>a</a>", 3)]
    [Arguments("<!-- a\n--> <a href='missing.md'>a</a>", 4)]
    [Arguments("<div>\n<!-- a\nb --> <a href='missing.md'>a</a>\n</div>", 5)]
    [Arguments("<!--> <a href='missing.md'>a</a> -->", 3)]
    public async Task Reports_the_line_of_each_kind_of_link(string markdown, int line) =>
        await Assert.That(Check(markdown)).IsEquivalentTo(
            [$"docs/page.md:{line}: missing.md (docs/missing.md does not exist, or is not added to Git)"]);

    [Test]
    [Arguments("```\n[a](missing.md)\n```")]
    [Arguments("text\n\n    [a](missing.md)")]
    [Arguments("`[a](missing.md)`")]
    [Arguments("<!-- <a href=\"missing.md\">a</a> -->")]
    [Arguments("text <!-- <a href=\"missing.md\">a</a> -->")]
    [Arguments("text <!--\n<a href=\"missing.md\">a</a>\n--> text")]
    [Arguments("<div>\n<!-- <a href=\"missing.md\">a</a> -->\n</div>")]
    [Arguments("<!-- a\n\n<a href=\"missing.md\">a</a>")]
    public async Task Ignores_code_and_comments(string markdown) => await Assert.That(Check(markdown)).IsEmpty();

    private static IReadOnlyList<string> Check(string markdown)
    {
        var files = new Dictionary<string, string>
        {
            ["README.md"] = "",
            ["docs/page.md"] = $"# Start\n\n{markdown}\n",
            ["docs/guide.md"] = "# Set up\n",
            ["src/README.md"] = "# Library\n",
            ["src/a b.cs"] = "",
        };

        return new LinkChecker(files.Keys, file => files[file]).FindBrokenLinks();
    }
}
