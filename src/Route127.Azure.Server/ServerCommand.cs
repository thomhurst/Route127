using System.Net;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Server;

/// <summary>Runs the emulator until the process receives SIGTERM or SIGINT.</summary>
internal static class ServerCommand
{
    private static readonly TimeSpan ShutdownLimit = TimeSpan.FromSeconds(2);

    public static async Task<int> RunAsync(int httpPort)
    {
        // Not disposed, because a second signal can still arrive while the process ends.
        var shutdown = new CancellationTokenSource();
        // Registered before the server starts, so a signal during start-up also ends the process cleanly.
        using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, RequestShutdown);
        using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, RequestShutdown);

        using var loggerFactory = LoggerFactory.Create(logging => logging
            .AddSimpleConsole(console => console.SingleLine = true)
            .AddFilter("Microsoft", LogLevel.Warning)
            // The host logs a failed start with a stack trace and then throws. Program prints that failure as one line.
            .AddFilter("Microsoft.Extensions.Hosting", LogLevel.None));

        try
        {
            await using var server = await EmulatorServer.StartAsync(
                new EmulatorServerOptions
                {
                    ListenAddress = IPAddress.IPv6Any,
                    AmqpPort = EmulatorPorts.Amqp,
                    HttpPort = httpPort,
                    LoggerFactory = loggerFactory,
                },
                shutdown.Token);

            await Task.Delay(Timeout.Infinite, shutdown.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await server.StopAsync(ShutdownLimit);
        }
        catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
        {
            // A signal arrived before the server was ready.
        }

        return 0;

        void RequestShutdown(PosixSignalContext context)
        {
            // Stops the runtime from ending the process before the server has stopped.
            context.Cancel = true;
            shutdown.Cancel();
        }
    }
}
