namespace Route127.Documentation.Checks;

public class AnchorTests
{
    [Test]
    [Arguments("# What it's for, and *why*?", "what-its-for-and-why")]
    [Arguments("## `Config.json` and `snake_case`", "configjson-and-snake_case")]
    [Arguments("## The [guide](guide.md#set-up) of _today_", "the-guide-of-today")]
    [Arguments("## A – B & C &amp; D", "a--b--c--d")]
    [Arguments("## Closed ##", "closed")]
    [Arguments("## Größe 2", "größe-2")]
    [Arguments("Underlined\n---", "underlined")]
    [Arguments("- item\n\n  ## In a list", "in-a-list")]
    [Arguments("text <a id=\"Own\"></a>", "own")]
    public async Task Heading_has_the_anchor_of_GitHub(string markdown, string anchor) =>
        await Assert.That(MarkdownPage.Parse(markdown).Anchors).IsEquivalentTo([anchor]);

    [Test]
    public async Task Repeated_headings_get_the_next_free_number() =>
        await Assert.That(MarkdownPage.Parse("# A\n# A 1\n# A\n# a!\n# A 1").Anchors).IsEquivalentTo(["a", "a-1", "a-2", "a-3", "a-1-1"]);

    [Test]
    [Arguments("```shell\n# comment\n```")]
    [Arguments("~~~~\n~~~\n# comment\n~~~~")]
    [Arguments("- item\n\n  ```shell\n  # comment\n  ```")]
    [Arguments("text\n\n    # comment")]
    [Arguments("---\n# comment\ntitle: a\n---")]
    [Arguments("#hashtag")]
    public async Task Other_lines_with_a_hash_are_not_headings(string markdown) =>
        await Assert.That(MarkdownPage.Parse(markdown).Anchors).IsEmpty();
}
