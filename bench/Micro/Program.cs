using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Environments;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using Route127.Bench.Common;

namespace Route127.Bench.Micro;

internal static class Program
{
    /// <summary>Takes the arguments of BenchmarkDotNet, for example <c>--filter '*Histogram*'</c>.</summary>
    internal static async Task<int> Main(string[] arguments)
    {
        var startedAt = DateTimeOffset.UtcNow;
        var environment = (await EnvironmentFacts.ReadHostAsync(CancellationToken.None)).Or(EnvironmentFacts.ReadLocal());

        // Every benchmark runs twice, because the container uses Native AOT and the NuGet package uses the normal
        // runtime. The identifiers are the server modes of the result files.
        var config = ManualConfig.Create(DefaultConfig.Instance)
            .AddDiagnoser(MemoryDiagnoser.Default)
            .AddJob(Job.Default.WithRuntime(CoreRuntime.Core11_0).WithId(ServerModes.InProcessJit))
            .AddJob(Job.Default.WithRuntime(NativeAotRuntime.Net11_0).WithId(ServerModes.InProcessNativeAot));

        var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(arguments, config).ToArray();
        var results = new ResultExporter(config.ArtifactsPath ?? DefaultConfig.Instance.ArtifactsPath!, environment, startedAt).Export(summaries);

        // Listing the benchmarks gives no summaries, and is not a failure.
        return summaries.Any(summary => summary.HasCriticalValidationErrors) || results.Any(result => result.Failure is not null) ? 1 : 0;
    }
}
