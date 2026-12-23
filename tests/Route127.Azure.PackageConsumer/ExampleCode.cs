namespace Route127.Azure.PackageConsumer;

/// <summary>Compares the C# code of a page with the regions of source files. Route127.Azure.ContainerPackageConsumer also compiles this file.</summary>
internal static class ExampleCode
{
    /// <summary>Fails unless the C# blocks of the page are the examples in these files, in this order, and there are no others.</summary>
    public static async Task AssertPageHasExamples(string page, string examplesDirectory, params string[] examples)
    {
        var blocks = GetCSharpBlocks(await File.ReadAllLinesAsync(page));

        await Assert.That(blocks.Count).IsEqualTo(examples.Length);
        for (var i = 0; i < examples.Length; i++)
        {
            var source = Path.Combine(examplesDirectory, examples[i]);
            await Assert.That(blocks[i]).IsEqualTo(GetExample(await File.ReadAllLinesAsync(source)));
        }
    }

    private static List<string> GetCSharpBlocks(string[] lines)
    {
        var blocks = new List<string>();
        List<string>? block = null;
        var isCSharp = false;
        var indentation = 0;
        foreach (var line in lines)
        {
            if (!line.TrimStart().StartsWith("```", StringComparison.Ordinal))
            {
                // In a list, the whole block has the indentation of its fence.
                block?.Add(line[Math.Min(indentation, line.Length - line.TrimStart().Length)..]);
            }
            else if (block is null)
            {
                block = [];
                indentation = line.Length - line.TrimStart().Length;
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
