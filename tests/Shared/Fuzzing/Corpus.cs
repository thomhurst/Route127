namespace Route127.Tests.Shared.Fuzzing;

/// <summary>
/// Reads the inputs in <c>tests/corpus</c>. A project embeds those that it uses, because a Native AOT binary can run without
/// the source files.
/// </summary>
internal static class Corpus
{
    /// <summary>Returns the embedded inputs whose resource name starts with a prefix, in the same order everywhere.</summary>
    public static FuzzInput[] Load(string prefix)
    {
        var assembly = typeof(Corpus).Assembly;
        return
        [
            .. assembly.GetManifestResourceNames()
                .Where(name => name.StartsWith(prefix, StringComparison.Ordinal))
                .Order(StringComparer.Ordinal)
                .Select(name =>
                {
                    using var stream = assembly.GetManifestResourceStream(name)!;
                    var bytes = new byte[stream.Length];
                    stream.ReadExactly(bytes);
                    return new FuzzInput(name, bytes);
                }),
        ];
    }
}
