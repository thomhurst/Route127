using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.NoEmit;
using Route127.Bench.Common;
using Route127.Bench.Micro;

namespace Route127.Bench.Tests;

public class ResultExporterTests
{
    [Test]
    public async Task Writes_the_results_to_the_directory_from_the_command_line()
    {
        var directory = Directory.CreateTempSubdirectory("route127-bench-").FullName;
        try
        {
            // One call in this process is enough, because the test is about the file and not about the numbers.
            var config = ManualConfig.CreateEmpty()
                .WithOptions(ConfigOptions.DisableOptimizationsValidator)
                .AddJob(Job.Dry.WithToolchain(InProcessNoEmitToolchain.Default).WithId(ServerModes.InProcessJit));
            var summaries = BenchmarkSwitcher.FromTypes([typeof(SampleBenchmarks)])
                .Run(["--filter", "*", "--artifacts", directory], config)
                .ToArray();

            var results = new ResultExporter(EnvironmentFacts.ReadLocal(), DateTimeOffset.UnixEpoch).Export(summaries);

            await Assert.That(results.Single().Failure).IsNull();
            await Assert.That(File.Exists(Path.Combine(directory, "micro-in-process-jit-19700101-000000.json"))).IsTrue();
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    public class SampleBenchmarks
    {
        [Benchmark]
        public int Add() => Environment.TickCount + 1;
    }
}
