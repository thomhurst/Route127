using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Environments;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.NativeAot;
using Route127.Bench.Common;
using Architecture = System.Runtime.InteropServices.Architecture;
using RuntimeInformation = System.Runtime.InteropServices.RuntimeInformation;

namespace Route127.Bench.Micro;

internal static class Program
{
    /// <summary>
    /// Takes the arguments of BenchmarkDotNet, for example <c>--filter '*Histogram*'</c>, or <c>allocations</c> to check the
    /// allocations of every benchmark. With <c>jit</c> or <c>native-aot</c> as the first argument, only that runtime is measured.
    /// </summary>
    internal static async Task<int> Main(string[] arguments)
    {
        if (arguments is ["allocations", .. var rest])
        {
            return AllocationCheck.Run(rest);
        }

        var config = CreateConfig();
        if (arguments is ["jit" or "native-aot", .. var others])
        {
            config = CreateConfig(arguments[0] == "jit" ? OnNormalRuntime(Job.Default) : OnNativeAot(Job.Default));
            arguments = others;
        }

        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = (await EnvironmentFacts.ReadHostAsync(CancellationToken.None)).Or(EnvironmentFacts.ReadLocal());

        var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(arguments, config).ToArray();
        var results = new ResultExporter(environment, startedAt).Export(summaries);

        // Listing the benchmarks gives no summaries, and is not a failure.
        return summaries.Any(summary => summary.HasCriticalValidationErrors) || results.Any(result => result.Failure is not null) ? 1 : 0;
    }

    /// <summary>
    /// Every benchmark runs twice, because the container uses Native AOT and the NuGet package uses the normal runtime.
    /// The identifiers are the server modes of the result files.
    /// </summary>
    internal static IConfig CreateConfig() => CreateConfig(OnNormalRuntime(Job.Default), OnNativeAot(Job.Default));

    private static IConfig CreateConfig(params Job[] jobs) => ManualConfig.Create(DefaultConfig.Instance)
        .AddDiagnoser(MemoryDiagnoser.Default)
        .AddJob(jobs);

    /// <summary>Runs a job on the normal runtime, under the server mode of its result file.</summary>
    internal static Job OnNormalRuntime(Job job) => job.WithRuntime(CoreRuntime.Core11_0).WithId(ServerModes.InProcessJit);

    /// <summary>Runs a job with Native AOT, under the server mode of its result file.</summary>
    internal static Job OnNativeAot(Job job) => job
        .WithToolchain(CsProjNativeAotToolchain.From(NativeAotRuntime.Net11_0, new NativeAotSettings { InstructionSet = DefaultInstructionSet }))
        .WithId(ServerModes.InProcessNativeAot);

    /// <summary>
    /// The instruction set that Native AOT compiles for when a project sets none, as the server does. Without it,
    /// BenchmarkDotNet compiles for the processor of this machine. That is not the code that the container runs, and on
    /// some processors, such as AMD Zen 4, the benchmark process then never ends:
    /// https://github.com/dotnet/runtime/issues/135603.
    /// </summary>
    private static string DefaultInstructionSet => RuntimeInformation.ProcessArchitecture switch
    {
        Architecture.X64 => "x86-64-v2",
        Architecture.Arm64 => "armv8-a",
        var other => throw new PlatformNotSupportedException($"The micro benchmarks do not support {other}."),
    };
}
