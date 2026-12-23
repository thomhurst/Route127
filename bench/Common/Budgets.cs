using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Route127.Bench.Common;

/// <summary>The budget of one metric on one architecture.</summary>
/// <param name="AllowancePercent">How far outside the budget a value can be, because hosted machines have different processors.</param>
public sealed record MetricLimit(double Budget, double AllowancePercent);

/// <summary>The budgets of one metric.</summary>
/// <param name="Limits">The budget and its allowance, by architecture as <see cref="EnvironmentFacts.Architecture"/> names it.</param>
public sealed record MetricBudget(string Name, string Unit, SortedDictionary<string, MetricLimit> Limits);

/// <summary>The budgets of one run, and the settings that they apply to.</summary>
/// <param name="TransparentHugePages">The setting of the machine, or null when it does not matter.</param>
/// <param name="Parameters">All parameters of the run. A run with another parameter measures something else.</param>
public sealed record RunBudget(
    string Item,
    string Scenario,
    ContainerLimits Server,
    string? TransparentHugePages,
    SortedDictionary<string, string> Parameters,
    IReadOnlyList<MetricBudget> Metrics)
{
    /// <summary>Lists the settings of a result that are not those of the budget. The result is comparable when there are none.</summary>
    internal IReadOnlyList<string> FindDifferences(BenchResult result)
    {
        var differences = new List<string>();
        Add("server mode", ServerModes.ContainerNativeAot, result.ServerMode);
        Add("server CPUs", Format(Server.Cpus), Format(result.Environment.ContainerLimits?.Cpus));
        Add("server memory", Server.Memory, result.Environment.ContainerLimits?.Memory);
        Add("server environment", null, result.Environment.ServerEnvironment);
        // Results from before the tools could use TLS do not name the transport.
        Add("transport", "tcp", result.Environment.Transport ?? "tcp");
        if (TransparentHugePages is not null)
        {
            Add("transparent huge pages", TransparentHugePages, result.Environment.TransparentHugePages);
        }

        foreach (var name in Parameters.Keys.Union(result.Parameters.Keys).Order(StringComparer.Ordinal))
        {
            Add(name, Parameters.GetValueOrDefault(name), result.Parameters.GetValueOrDefault(name));
        }

        return differences;

        void Add(string name, string? expected, string? actual)
        {
            if (expected != actual)
            {
                differences.Add($"{name} is {actual ?? "not set"} and not {expected ?? "unset"}");
            }
        }

        static string? Format(double? value) => value?.ToString(CultureInfo.InvariantCulture);
    }
}

/// <summary>Compares results with the budgets in <c>bench/budgets.json</c>.</summary>
public static class Budgets
{
    public static IReadOnlyList<RunBudget> Read(string path)
    {
        try
        {
            return JsonSerializer.Deserialize(File.ReadAllText(path), BudgetsJson.Default.RunBudgetArray) is { Length: > 0 } budgets
                ? budgets
                : throw new InvalidDataException($"{path} has no budgets.");
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException($"{path} is not a file with budgets: {exception.Message}", exception);
        }
    }

    /// <summary>
    /// Compares the median of all results that have the settings of a budget. A budget without a value fails, because it
    /// could otherwise stop protecting anything without anybody noticing.
    /// </summary>
    /// <exception cref="InvalidDataException">The results do not all come from one known architecture.</exception>
    public static BudgetCheck Check(IReadOnlyList<RunBudget> budgets, IReadOnlyList<BenchResult> results)
    {
        var architectures = results.Select(result => result.Environment.Architecture).Distinct().ToArray();
        if (architectures is not [{ } architecture])
        {
            throw new InvalidDataException(architectures.Length == 0
                ? "There are no results to compare with the budgets."
                : $"The results must come from one architecture, but they come from: {string.Join(", ", architectures.Select(name => name ?? "unknown"))}.");
        }

        return new BudgetCheck(architecture, results.Select(result => result.Environment.CpuModel).FirstOrDefault(model => model is not null), [.. budgets.SelectMany(budget => CheckRun(budget, architecture, results))]);
    }

    private static IEnumerable<BudgetComparison> CheckRun(RunBudget budget, string architecture, IReadOnlyList<BenchResult> results)
    {
        var candidates = results
            .Where(result => result.Scenario == budget.Scenario)
            .Select(result => (Result: result, Differences: budget.FindDifferences(result)))
            .ToArray();
        var runs = candidates.Where(candidate => candidate.Differences.Count == 0).Select(candidate => candidate.Result).ToArray();
        var problem = runs switch
        {
            [] when candidates.Length == 0 => $"There is no result of {budget.Scenario}.",
            [] => $"No result has the settings of the budget. In the closest one, {string.Join(", ", candidates.MinBy(candidate => candidate.Differences.Count).Differences)}.",
            _ => runs.FirstOrDefault(run => run.Failure is not null) is { } failed ? $"A run failed: {failed.Failure}" : null,
        };
        return budget.Metrics.Select(metric => CheckMetric(budget.Item, metric, architecture, runs, problem));
    }

    private static BudgetComparison CheckMetric(string item, MetricBudget budget, string architecture, BenchResult[] runs, string? problem)
    {
        var limit = budget.Limits.GetValueOrDefault(architecture);
        problem ??= limit is null ? "There is no budget for this architecture." : null;
        var measured = new List<Metric>();
        foreach (var run in problem is null ? runs : [])
        {
            var metric = run.Metrics.FirstOrDefault(metric => metric.Name == budget.Name);
            if (metric is not { Value: not null })
            {
                problem = $"A run has no value. {metric?.Note}".TrimEnd();
                break;
            }

            if (metric.Unit != budget.Unit || metric.Better == Better.Neither)
            {
                problem = $"The value is in {metric.Unit} and cannot be compared with a budget in {budget.Unit}.";
                break;
            }

            measured.Add(metric);
        }

        return problem is null
            ? new BudgetComparison(item, budget, limit, Percentiles.Median(measured.Select(metric => metric.Value!.Value)), measured[0].Better, runs.Length, null, measured.Select(metric => metric.Note).FirstOrDefault(note => note is not null))
            : new BudgetComparison(item, budget, limit, null, Better.Neither, runs.Length, problem);
    }
}

/// <summary>One metric and its budget.</summary>
/// <param name="Measured">The median of the runs, or null when <paramref name="Problem"/> says why there is none.</param>
/// <param name="Note">What the tool said about a measured value, for example that it comes from too few runs.</param>
public sealed record BudgetComparison(
    string Item, MetricBudget Metric, MetricLimit? Limit, double? Measured, Better Better, int Runs, string? Problem, string? Note = null)
{
    /// <summary>The worst value that passes: the budget with its allowance.</summary>
    public double? WorstAllowed => Limit is null ? null : Limit.Budget * (100 + (Better == Better.Higher ? -Limit.AllowancePercent : Limit.AllowancePercent)) / 100;

    /// <summary>True for a value outside its budget and the allowance. A value exactly on the limit is within it.</summary>
    public bool IsMiss => IsWorseThan(WorstAllowed);

    public bool IsWithinAllowance => !IsWorseThan(WorstAllowed) && IsWorseThan(Limit?.Budget);

    public bool Passed => Problem is null && !IsMiss;

    private bool IsWorseThan(double? limit) => Better == Better.Higher ? Measured < limit : Measured > limit;
}

/// <summary>The outcome for one architecture.</summary>
public sealed record BudgetCheck(string Architecture, string? CpuModel, IReadOnlyList<BudgetComparison> Comparisons)
{
    public bool Passed => Comparisons.All(comparison => comparison.Passed);

    /// <summary>Formats the outcome as Markdown, for the console and for the summary of a CI job.</summary>
    public string Format()
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture, $"### Budgets for {Architecture}, on {CpuModel ?? "an unknown processor"}\n\n");
        text.Append("| Item | Metric | Unit | Budget | Allowance | Measured | Runs | Result |\n|---|---|---|---:|---:|---:|---:|---|\n");
        foreach (var comparison in Comparisons)
        {
            var bound = comparison.Better switch
            {
                Better.Lower => " or less",
                Better.Higher => " or more",
                _ => "",
            };
            var outcome = comparison switch
            {
                { Problem: { } problem } => $"**NOT MEASURED.** {problem}",
                { IsMiss: true } => $"**MISSED.** {comparison.Note}",
                { IsWithinAllowance: true } => $"Passed, outside the budget but within the allowance. {comparison.Note}",
                _ => $"Passed. {comparison.Note}",
            };
            outcome = outcome.ReplaceLineEndings(" ").Replace("|", "\\|", StringComparison.Ordinal).TrimEnd();
            text.Append(CultureInfo.InvariantCulture, $"| {comparison.Item} | {comparison.Metric.Name} | {comparison.Metric.Unit} | {comparison.Limit?.Budget:#,0.##}{bound} | {comparison.Limit?.AllowancePercent:0.##}% | {comparison.Measured:#,0.##} | {comparison.Runs} | {outcome} |\n");
        }

        return text.Append('\n').ToString();
    }
}

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(RunBudget[]))]
internal sealed partial class BudgetsJson : JsonSerializerContext;
