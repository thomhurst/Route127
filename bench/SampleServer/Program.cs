using System.Net;
using System.Runtime.InteropServices;

namespace Route127.Bench.SampleServer;

/// <summary>
/// Stands in for the Route127 image in the tests of the benchmark tools. Set SAMPLE_AMQP=false to act like a server
/// that does not speak AMQP yet.
/// </summary>
internal static class Program
{
    internal static async Task Main()
    {
        using var stop = new CancellationTokenSource();
        using var terminate = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
        {
            context.Cancel = true;
            stop.Cancel();
        });

        using var broker = Environment.GetEnvironmentVariable("SAMPLE_AMQP") == "false"
            ? null
            : new FakeServiceBus("0.0.0.0", 5672);

        try
        {
            await HealthServer.RunAsync(IPAddress.Any, 5300, stop.Token);
        }
        catch (OperationCanceledException)
        {
        }
    }
}
