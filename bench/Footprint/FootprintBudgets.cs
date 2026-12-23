using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>The stored values of one architecture. A new result may be larger by the margin of each value.</summary>
/// <param name="TransparentHugePages">
/// The setting of the machine that measured <paramref name="MemoryIdle"/>. The same program needs more than twice the memory
/// with another setting.
/// </param>
internal sealed record FootprintBudget(long BinarySize, long ImageSizeCompressed, long MemoryIdle, string TransparentHugePages);

/// <summary>The stored values by architecture, as <see cref="EnvironmentFacts.Architecture"/> names it.</summary>
internal sealed class FootprintBudgets : SortedDictionary<string, FootprintBudget>
{
    private const string BinarySize = "binary-size";
    private const string ImageSizeCompressed = "image-size-compressed";

    /// <summary>The cgroup value is not used, because it varies by more than 20% between runs of the same image.</summary>
    private const string MemoryIdle = $"{MemoryProbe.IdleRow}-rss";

    private const int SizeMarginPercent = 2;
    private const int MemoryMarginPercent = 10;

    public FootprintBudgets()
        : base(StringComparer.Ordinal)
    {
    }

    public static FootprintBudgets Read(string path)
    {
        try
        {
            return JsonSerializer.Deserialize(File.ReadAllText(path), FootprintBudgetsJson.Default.FootprintBudgets)
                ?? throw new InvalidDataException($"{path} has no values.");
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException($"{path} is not a file with stored values: {exception.Message}", exception);
        }
    }

    public void Write(string path) => File.WriteAllText(path, Serialize(this));

    /// <summary>Takes the values of a result as the stored values of its architecture.</summary>
    public void Set(BenchResult result) => this[ArchitectureOf(result)] = ToBudget(result);

    /// <summary>Compares a result with the stored values of its architecture.</summary>
    public FootprintCheck Check(BenchResult result)
    {
        var architecture = ArchitectureOf(result);
        var measured = ToBudget(result);
        var entry = Serialize(new FootprintBudgets { [architecture] = measured });
        if (!TryGetValue(architecture, out var budget))
        {
            return new FootprintCheck(architecture, [], entry);
        }

        var memoryIsComparable = budget.TransparentHugePages == measured.TransparentHugePages;
        return new FootprintCheck(
            architecture,
            [
                new FootprintComparison(BinarySize, budget.BinarySize, measured.BinarySize, SizeMarginPercent),
                new FootprintComparison(ImageSizeCompressed, budget.ImageSizeCompressed, measured.ImageSizeCompressed, SizeMarginPercent),
                new FootprintComparison(MemoryIdle, budget.MemoryIdle, measured.MemoryIdle, MemoryMarginPercent, memoryIsComparable
                    ? null
                    : $"The stored value is for transparent huge pages '{budget.TransparentHugePages}', and this machine has '{measured.TransparentHugePages}'."),
            ],
            entry);
    }

    private static string Serialize(FootprintBudgets budgets) =>
        JsonSerializer.Serialize(budgets, FootprintBudgetsJson.Default.FootprintBudgets) + "\n";

    private static string ArchitectureOf(BenchResult result) =>
        result.Environment.Architecture ?? throw new InvalidDataException("The result does not name its architecture.");

    private static FootprintBudget ToBudget(BenchResult result)
    {
        if (result.Tool != "footprint" || result.Failure is not null)
        {
            throw new InvalidDataException("The result is not one of a footprint run that worked.");
        }

        if (result.Environment.ServerEnvironment is { } environment)
        {
            throw new InvalidDataException($"The stored values are for the image as it is, but the result is for a server with {environment}.");
        }

        return new FootprintBudget(
            ValueOf(BinarySize),
            ValueOf(ImageSizeCompressed),
            ValueOf(MemoryIdle),
            result.Environment.TransparentHugePages ?? "unknown");

        // A value that is missing must fail the check. It could otherwise stop checking without anybody noticing.
        long ValueOf(string name)
        {
            var metric = result.Metrics.FirstOrDefault(metric => metric.Name == name);
            return (long?)metric?.Value ?? throw new InvalidDataException($"The result has no value for {name}. {metric?.Note}".TrimEnd());
        }
    }
}

/// <summary>One value and its stored value, in bytes.</summary>
/// <param name="NotComparable">Why the two values cannot be compared, or null.</param>
internal sealed record FootprintComparison(string Metric, long Budget, long Measured, int MarginPercent, string? NotComparable = null)
{
    public bool IsFailure => NotComparable is null && Exceeds(Measured, Budget);

    /// <summary>True when the value is so much smaller that a later increase could go unnoticed.</summary>
    public bool IsGain => NotComparable is null && Exceeds(Budget, Measured);

    // In whole numbers, so that a value exactly on the limit passes.
    private bool Exceeds(long value, long reference) => value * 100 > reference * (100 + MarginPercent);
}

/// <summary>The outcome for one architecture.</summary>
/// <param name="Comparisons">Empty when nothing is stored for the architecture.</param>
/// <param name="MeasuredEntry">The measured values, in the format of the file with stored values.</param>
internal sealed record FootprintCheck(string Architecture, IReadOnlyList<FootprintComparison> Comparisons, string MeasuredEntry)
{
    public bool Passed => Comparisons.Count > 0 && !Comparisons.Any(comparison => comparison.IsFailure);

    /// <summary>Formats the outcome as Markdown, for the console and for the summary of a CI job.</summary>
    public string Format()
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture, $"### Stored values for {Architecture}\n\n");
        if (Comparisons.Count == 0)
        {
            text.Append("**FAILED: nothing is stored for this architecture.**\n\n");
        }
        else
        {
            text.Append("| Metric | Stored | Measured | Change | Allowed | Result |\n|---|---:|---:|---:|---:|---|\n");
            foreach (var comparison in Comparisons)
            {
                var change = 100.0 * (comparison.Measured - comparison.Budget) / comparison.Budget;
                var outcome = comparison switch
                {
                    { NotComparable: { } reason } => $"Not compared. {reason}",
                    { IsFailure: true } => "**FAILED**",
                    { IsGain: true } => "Passed. Lower the stored value to keep the gain",
                    _ => "Passed",
                };
                text.Append(CultureInfo.InvariantCulture, $"| {comparison.Metric} | {comparison.Budget:N0} | {comparison.Measured:N0} | {change:+0.00;-0.00;0.00}% | +{comparison.MarginPercent}% | {outcome} |\n");
            }

            text.Append('\n');
        }

        if (!Passed || Comparisons.Any(comparison => comparison.IsGain || comparison.NotComparable is not null))
        {
            text.Append(CultureInfo.InvariantCulture, $"bench/README.md explains when to change a stored value. These are the measured values:\n\n```json\n{MeasuredEntry}```\n\n");
        }

        return text.ToString();
    }
}

[JsonSourceGenerationOptions(
    WriteIndented = true,
    NewLine = "\n",
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(FootprintBudgets))]
internal sealed partial class FootprintBudgetsJson : JsonSerializerContext;
