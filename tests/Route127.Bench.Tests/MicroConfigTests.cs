using BenchmarkDotNet.Toolchains;
using BenchmarkDotNet.Toolchains.NativeAot;
using Route127.Bench.Common;
using Route127.Bench.Micro;

namespace Route127.Bench.Tests;

public class MicroConfigTests
{
    [Test]
    public async Task Native_AOT_does_not_compile_for_the_processor_of_this_machine()
    {
        var job = Program.CreateConfig().GetJobs().Single(job => job.Id == ServerModes.InProcessNativeAot);

        // When this is empty, BenchmarkDotNet uses "native", which can hang: https://github.com/dotnet/runtime/issues/135603.
        var settings = (NativeAotSettings)((IHasSettings)job.Infrastructure.Toolchain!).Settings;
        await Assert.That(settings.InstructionSet).IsNotEmpty().And.IsNotEqualTo("native");
    }
}
