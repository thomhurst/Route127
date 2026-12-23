using System.CommandLine;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Loggers;
using BenchmarkDotNet.Running;
using Route127.Bench.Common;

namespace Route127.Bench.Micro;

/// <summary>
/// Compares what every benchmark allocates with the values in <c>allocations.json</c>. Allocated bytes do not depend on how
/// busy the machine is, so unlike times they can be checked on any runner.
/// </summary>
internal static class AllocationCheck
{
    private const int FailedExitCode = 1;

    /// <summary>
    /// Enough calls that memory which the runtime or BenchmarkDotNet allocates beside them is less than half a byte for each,
    /// which rounding removes.
    /// </summary>
    private const int Calls = 16_384;

    public static int Run(string[] arguments)
    {
        var budgets = new Option<string>("--budgets") { Description = "The file with the allowed values.", DefaultValueFactory = _ => "bench/Micro/allocations.json" };
        var artifacts = new Option<string?>("--artifacts") { Description = "The directory for the files of BenchmarkDotNet." };
        var update = new Option<bool>("--update") { Description = "Write the measured values to the file, instead of comparing them." };
        var command = new RootCommand("Checks how much every micro benchmark allocates.") { budgets, artifacts, update };
        command.SetAction(parsed => Run(parsed.GetValue(budgets)!, parsed.GetValue(artifacts), parsed.GetValue(update)));
        return command.Parse(arguments).Invoke();
    }

    internal static IConfig CreateConfig()
    {
        // A fixed number of calls gives the same share of what is allocated once in a while, such as a larger array. A
        // background collection makes the count of the runtime wrong, see tests/Shared/Allocations.cs.
        var job = Job.Default
            .WithLaunchCount(1).WithWarmupCount(1).WithIterationCount(1).WithInvocationCount(Calls).WithUnrollFactor(1)
            .WithGcConcurrent(false);

        return ManualConfig.CreateEmpty()
            .AddLogger(ConsoleLogger.Default)
            .AddColumnProvider(DefaultConfig.Instance.GetColumnProviders().ToArray())
            .AddDiagnoser(MemoryDiagnoser.Default)
            // The optimizing compiler can keep objects on the stack, so the result would depend on when it replaces the code.
            .AddJob(Program.OnNormalRuntime(job.WithEnvironmentVariable("DOTNET_TieredCompilation", "0")))
            .AddJob(Program.OnNativeAot(job));
    }

    private static int Run(string budgetsPath, string? artifacts, bool update)
    {
        var config = CreateConfig();
        if (artifacts is not null)
        {
            config = config.WithArtifactsPath(artifacts);
        }

        var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(["--filter", "*"], config).ToArray();
        var results = new ResultExporter(EnvironmentFacts.ReadLocal(), TimeProvider.System.GetUtcNow()).Export(summaries);
        var failures = results.Select(result => result.Failure).OfType<string>().ToArray();
        if (results.Count == 0 || failures.Length > 0 || summaries.Any(summary => summary.HasCriticalValidationErrors))
        {
            Console.Error.WriteLine($"The benchmarks did not run. {string.Join(" ", failures)}");
            return FailedExitCode;
        }

        var measured = AllocationBudgets.From(results);
        if (update)
        {
            measured.Write(budgetsPath);
            Console.WriteLine($"Wrote {budgetsPath}.");
            return 0;
        }

        var differences = AllocationBudgets.Read(budgetsPath).Compare(measured);
        foreach (var difference in differences)
        {
            Console.WriteLine($"{(difference.IsFailure ? "FAILED: " : "")}{difference}");
        }

        if (differences.Any(difference => difference.IsFailure))
        {
            Console.WriteLine("bench/README.md explains how to change a budget.");
            return FailedExitCode;
        }

        Console.WriteLine("No benchmark allocates more than its budget.");
        return 0;
    }
}
