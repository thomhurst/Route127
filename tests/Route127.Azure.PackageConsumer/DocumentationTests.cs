namespace Route127.Azure.PackageConsumer;

/// <summary>Checks that the C# code in the documentation is the code that the tests in <c>Examples</c> run.</summary>
public class DocumentationTests
{
    // The only code that the pages may have, in this order.
    private static readonly string[] Examples = ["SendAndReceive.cs", "EndALock.cs"];

    [Test]
    public Task Page_has_the_tested_examples() =>
        AssertHasExamples(Path.Combine(PackageTests.GetMetadata("DocumentationDirectory"), "in-process.md"));

    [Test]
    public Task Package_readme_has_the_tested_examples() =>
        AssertHasExamples(Path.Combine(PackageTests.PackageDirectory, "README.md"));

    private static async Task AssertHasExamples(string page)
    {
        var blocks = GetCSharpBlocks(await File.ReadAllLinesAsync(page));

        await Assert.That(blocks.Count).IsEqualTo(Examples.Length);
        for (var i = 0; i < Examples.Length; i++)
        {
            var source = Path.Combine(PackageTests.GetMetadata("ExamplesDirectory"), Examples[i]);
            await Assert.That(blocks[i]).IsEqualTo(GetExample(await File.ReadAllLinesAsync(source)));
        }
    }

    private static List<string> GetCSharpBlocks(string[] lines)
    {
        var blocks = new List<string>();
        List<string>? block = null;
        var isCSharp = false;
        foreach (var line in lines)
        {
            if (!line.TrimStart().StartsWith("```", StringComparison.Ordinal))
            {
                block?.Add(line);
            }
            else if (block is null)
            {
                block = [];
                var language = line.Trim().TrimStart('`').Split(' ')[0];
                isCSharp = language.ToLowerInvariant() is "csharp" or "cs" or "c#";
            }
            else
            {
                if (isCSharp)
                {
                    blocks.Add(string.Join('\n', block));
                }

                block = null;
            }
        }

        return blocks;
    }

    /// <summary>Joins the regions named "example" with an empty line, each without the indentation of its first line.</summary>
    private static string GetExample(string[] lines)
    {
        var regions = new List<string>();
        for (var start = Array.FindIndex(lines, IsStart); start >= 0; start = Array.FindIndex(lines, start + 1, IsStart))
        {
            var region = lines[(start + 1)..Array.FindIndex(lines, start, line => line.Trim() == "#endregion")];
            var indentation = region[0].Length - region[0].TrimStart().Length;
            regions.Add(string.Join('\n', region.Select(line => line.Length == 0 ? line : line[indentation..])));
        }

        return string.Join("\n\n", regions);

        static bool IsStart(string line) => line.Trim() == "#region example";
    }
}
