using System.Globalization;

namespace Route127.Tests.Shared.Fuzzing;

/// <summary>
/// How much the fuzz tests do. Without the environment variables they do the same in every run. The nightly job in
/// <c>.github/workflows/fuzz.yml</c> sets them.
/// </summary>
internal static class FuzzSettings
{
    /// <summary>Another seed than the fixed one of the test.</summary>
    public const string SeedVariable = "ROUTE127_FUZZ_SEED";

    /// <summary>The seconds that each test runs, instead of a fixed number of mutations.</summary>
    public const string SecondsVariable = "ROUTE127_FUZZ_SECONDS";

    /// <summary>The directory for inputs that failed.</summary>
    public const string FailuresVariable = "ROUTE127_FUZZ_FAILURES";

    /// <summary>The directory for inputs that failed. By default it is next to the test binary.</summary>
    public static string FailureDirectory =>
        Environment.GetEnvironmentVariable(FailuresVariable) is { Length: > 0 } directory
            ? directory
            : Path.Combine(AppContext.BaseDirectory, "fuzz-failures");

    /// <summary>How long each fuzz test runs, or null for a fixed number of mutations.</summary>
    public static TimeSpan? Duration => Read(SecondsVariable) is { } seconds ? TimeSpan.FromSeconds(seconds) : null;

    /// <summary>Runs the inputs and their mutations with the settings of this run, and saves an input that fails.</summary>
    /// <returns>The number of mutations that ran. What a test expects of them has to depend on it, not on the usual number.</returns>
    public static async Task<int> RunWithSettingsAsync(this FuzzRunner runner, IReadOnlyList<FuzzInput> inputs, ulong seed, int mutations)
    {
        runner.FailureDirectory ??= FailureDirectory;
        if (Read(SeedVariable) is { } otherSeed)
        {
            seed = otherSeed;
        }

        var count = Duration is { } duration
            ? await runner.RunAsync(inputs, seed, duration)
            : await runner.RunAsync(inputs, seed, mutations);
        Console.WriteLine($"{inputs.Count} inputs and {count} mutations ran with seed {seed}.");
        return count;
    }

    private static ulong? Read(string variable) =>
        Environment.GetEnvironmentVariable(variable) is { Length: > 0 } text ? ulong.Parse(text, CultureInfo.InvariantCulture) : null;
}
