using System.Globalization;
using Route127.Bench.Common;
using Route127.Bench.Load.Mixed;

namespace Route127.Bench.Load;

internal static class LoadResult
{
    /// <summary>Runs the load and describes it as a result.</summary>
    public static async Task<BenchResult> RunAsync(
        ILoadTarget target,
        LoadOptions options,
        string serverMode,
        EnvironmentFacts hostFacts,
        Func<ProcessReading?> readServer,
        CancellationToken cancellationToken)
    {
        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = hostFacts.Or(EnvironmentFacts.ReadLocal());
        var outcome = await new LoadRun(target, options, TimeProvider.System, OpenLoop.WaitPreciselyAsync, readServer).RunAsync(cancellationToken);

        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "load",
            Scenario = $"{options.Mode.ToString().ToLowerInvariant()}/{options.Preset}",
            ServerMode = serverMode,
            StartedAt = startedAt,
            Failure = outcome.Failure,
            Environment = environment,
            Parameters = CreateParameters(target, options),
            Metrics = outcome.Metrics,
            MemorySamples = outcome.MemorySamples,
        };
    }

    /// <summary>Runs the mixed soak and describes it as a result.</summary>
    public static async Task<BenchResult> RunMixedSoakAsync(
        MixedSoak soak, MixedSoakOptions options, string serverMode, EnvironmentFacts hostFacts, CancellationToken cancellationToken)
    {
        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = hostFacts.Or(EnvironmentFacts.ReadLocal());
        var outcome = await soak.RunAsync(cancellationToken);
        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "load",
            Scenario = "mixed-soak",
            ServerMode = serverMode,
            StartedAt = startedAt,
            Failure = outcome.Failure,
            Environment = environment,
            Parameters = new(StringComparer.Ordinal)
            {
                ["client"] = ClientTypes.Sdk,
                ["clients"] = Format(options.Clients),
                ["durationSeconds"] = Format(options.Duration.TotalSeconds),
                ["messageBytes"] = Format(options.MessageBytes),
                [options.Rate is null ? "partOfPeak" : "rate"] = Format(options.Rate ?? options.Load),
            },
            Metrics = outcome.Metrics,
            MemorySamples = outcome.MemorySamples,
        };
    }

    /// <summary>Runs the load against the engine and the broker in this process.</summary>
    public static async Task<BenchResult> RunInProcessAsync(LoadOptions options, CancellationToken cancellationToken)
    {
        var tool = EnvironmentFacts.ReadLocal();
        var facts = await EnvironmentFacts.ReadHostAsync(cancellationToken) with
        {
            ServerDotnetVersion = tool.ToolDotnetVersion,
            ServerGcMode = tool.ToolGcMode,
        };
        return await RunAsync(
            new InProcessTarget([.. Enumerable.Range(0, options.Queues).Select(options.EntityOf)]),
            options,
            EnvironmentFacts.IsNativeAot ? ServerModes.InProcessNativeAot : ServerModes.InProcessJit,
            facts,
            () => null,
            cancellationToken);
    }

    private static SortedDictionary<string, string> CreateParameters(ILoadTarget target, LoadOptions options)
    {
        var parameters = new SortedDictionary<string, string>(StringComparer.Ordinal)
        {
            ["client"] = target.ClientType,
            ["clients"] = Format(options.Clients),
            ["entity"] = options.Entity,
            ["inFlight"] = Format(options.InFlight),
            ["messageBytes"] = Format(options.MessageBytes),
            ["warmUpSeconds"] = Format(options.WarmUp.TotalSeconds),
        };

        if (options.Messages is { } messages)
        {
            parameters["messages"] = Format(messages);
        }
        else
        {
            parameters["durationSeconds"] = Format(options.Duration.TotalSeconds);
        }

        if (options.Queues > 1)
        {
            parameters["queues"] = Format(options.Queues);
        }

        if (options.Held > 0)
        {
            parameters["held"] = Format(options.Held);
        }

        // Parameters and not facts of the machine, because runs with other CPUs are not comparable.
        if (options.ServerCpuSet is { } serverCpuSet)
        {
            parameters["serverCpuSet"] = serverCpuSet;
        }

        if (options.ClientCpuSet is { } clientCpuSet)
        {
            parameters["clientCpuSet"] = clientCpuSet;
        }

        if (options.Mode == LoadMode.Latency)
        {
            parameters["rate"] = Format(options.Rate);
        }

        return parameters;
    }

    private static string Format(double value) => value.ToString(CultureInfo.InvariantCulture);
}
