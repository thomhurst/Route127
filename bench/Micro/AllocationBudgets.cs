using System.Text.Json;
using System.Text.Json.Serialization;
using Route127.Bench.Common;

namespace Route127.Bench.Micro;

/// <summary>The bytes that each benchmark may allocate for one operation, by server mode and then by benchmark.</summary>
internal sealed class AllocationBudgets : SortedDictionary<string, SortedDictionary<string, double>>
{
    private const string MetricSuffix = "/allocated";

    public AllocationBudgets()
        : base(StringComparer.Ordinal)
    {
    }

    public static AllocationBudgets Read(string path) =>
        JsonSerializer.Deserialize(File.ReadAllText(path), AllocationBudgetsJson.Default.AllocationBudgets)
        ?? throw new InvalidDataException($"{path} has no budgets.");

    /// <summary>Takes the measured values as the budgets.</summary>
    public static AllocationBudgets From(IEnumerable<BenchResult> results)
    {
        var budgets = new AllocationBudgets();
        foreach (var result in results)
        {
            var values = new SortedDictionary<string, double>(StringComparer.Ordinal);
            foreach (var metric in result.Metrics.Where(metric => metric.Name.EndsWith(MetricSuffix, StringComparison.Ordinal)))
            {
                values.Add(
                    metric.Name[..^MetricSuffix.Length],
                    metric.Value ?? throw new InvalidDataException($"{metric.Name} was not measured on {result.ServerMode}."));
            }

            budgets.Add(result.ServerMode, values);
        }

        return budgets;
    }

    public void Write(string path) =>
        File.WriteAllText(path, JsonSerializer.Serialize(this, AllocationBudgetsJson.Default.AllocationBudgets) + "\n");

    /// <summary>Compares measured values with these budgets.</summary>
    /// <returns>One line for each value that is not equal to its budget.</returns>
    public IReadOnlyList<AllocationDifference> Compare(AllocationBudgets measured)
    {
        var differences = new List<AllocationDifference>();
        foreach (var mode in Keys.Union(measured.Keys).Order(StringComparer.Ordinal))
        {
            var budgets = GetValueOrDefault(this, mode);
            var values = GetValueOrDefault(measured, mode);
            foreach (var name in budgets.Keys.Union(values.Keys).Order(StringComparer.Ordinal))
            {
                double? budget = budgets.TryGetValue(name, out var stored) ? stored : null;
                double? value = values.TryGetValue(name, out var found) ? found : null;
                if (budget != value)
                {
                    differences.Add(new AllocationDifference(mode, name, budget, value));
                }
            }
        }

        return differences;
    }

    private static SortedDictionary<string, double> GetValueOrDefault(AllocationBudgets budgets, string mode) =>
        budgets.TryGetValue(mode, out var values) ? values : [];
}

/// <summary>A benchmark whose allocations are not those of its budget.</summary>
/// <param name="ServerMode">One of <see cref="ServerModes"/>.</param>
/// <param name="Benchmark">The name of the benchmark.</param>
/// <param name="Budget">The stored bytes for one operation, or null when there is no budget.</param>
/// <param name="Measured">The measured bytes for one operation, or null when the benchmark did not run.</param>
internal sealed record AllocationDifference(string ServerMode, string Benchmark, double? Budget, double? Measured)
{
    /// <summary>False only for a benchmark that allocates less than its budget.</summary>
    public bool IsFailure => Budget is null || Measured is null || Measured > Budget;

    public override string ToString() => $"{Benchmark} on {ServerMode} " + (Budget, Measured) switch
    {
        (null, _) => $"allocates {Measured} bytes and has no budget.",
        (_, null) => $"has a budget of {Budget} bytes but did not run.",
        _ when IsFailure => $"allocates {Measured} bytes, which is more than its budget of {Budget}.",
        _ => $"allocates {Measured} bytes, which is less than its budget of {Budget}. Lower the budget to keep the gain.",
    };
}

[JsonSourceGenerationOptions(WriteIndented = true, NewLine = "\n")]
[JsonSerializable(typeof(AllocationBudgets))]
internal sealed partial class AllocationBudgetsJson : JsonSerializerContext;
