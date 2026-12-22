using Route127.Bench.Common;
using Route127.Bench.Load;
using Route127.Bench.SampleServer;

namespace Route127.Bench.Tests;

/// <summary>Runs the official SDK against a fake server in this process.</summary>
public class SdkTargetTests
{
    [Test]
    [Arguments("send-single")]
    [Arguments("send-batch")]
    [Arguments("receive-and-delete")]
    [Arguments("peek-lock-complete")]
    [Arguments("processor")]
    [Arguments("fan-out-10")]
    public async Task Runs_the_preset_without_losing_a_message(string preset)
    {
        var outcome = await RunAsync(preset);

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "messages")).IsGreaterThanOrEqualTo(500);
    }

    [Test]
    public async Task Names_the_preset_that_the_server_does_not_support()
    {
        await Assert.That(() => RunAsync("sessions"))
            .Throws<UnsupportedTargetException>()
            .WithMessageContaining("cannot run the preset sessions on bench-session-queue");
    }

    private static async Task<LoadOutcome> RunAsync(string preset)
    {
        var port = Docker.FindFreePort();
        using var server = new FakeServiceBus("127.0.0.1", port);
        var target = new SdkTarget($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true");
        return await new LoadRun(
            target,
            LoadRunTests.CreateOptions(preset) with { Messages = 500 },
            TimeProvider.System,
            OpenLoop.WaitPreciselyAsync,
            () => null).RunAsync(CancellationToken.None);
    }
}
