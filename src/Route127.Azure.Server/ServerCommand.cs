using System.Net;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;
using Route127.Azure.Admin;
using Route127.Azure.Server.Logging;

namespace Route127.Azure.Server;

/// <summary>Runs the emulator until the process receives SIGTERM or SIGINT.</summary>
internal static partial class ServerCommand
{
    /// <summary>Where Microsoft's emulator reads its configuration. The image has a default file there.</summary>
    public const string ConfigPath = "/ServiceBus_Emulator/ConfigFiles/Config.json";

    // The directory of Microsoft's emulator. The names of its files are not documented.
    // https://learn.microsoft.com/azure/service-bus-messaging/overview-emulator
    private const string LogDirectory = "/home/app/EmulatorLogs";

    // Container tools wait for this exact text. The Testcontainers module for Java waits for nothing else:
    // https://github.com/testcontainers/testcontainers-java/blob/eed2ad757be0aff4192ac843c9acdc62fba16f81/modules/azure/src/main/java/org/testcontainers/azure/ServiceBusEmulatorContainer.java#L45
    private const string ReadinessLine = "Emulator Service is Successfully Up!";

    // Together the limit for a clean stop: 2 seconds. The console and the file each get the second one.
    private static readonly TimeSpan ShutdownLimit = TimeSpan.FromSeconds(1.5);
    private static readonly TimeSpan LogFlushLimit = TimeSpan.FromSeconds(0.25);

    // Only a blocked output needs this long.
    private static readonly TimeSpan ReadyFlushLimit = TimeSpan.FromSeconds(1);

    public static async Task<int> RunAsync(int httpPort, LogLevel logLevel, long? memoryBudgetInBytes, TlsSettings tls)
    {
        // Not disposed, because a second signal can still arrive while the process ends.
        var shutdown = new CancellationTokenSource();
        // Registered before the server starts, so a signal during start-up also ends the process cleanly.
        using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, RequestShutdown);
        using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, RequestShutdown);

        // Disposed last, to write what the server logs while it stops. Console.Out is a
        // synchronized writer, which holds its lock for a whole call to Write, and the queue passes whole lines in each
        // call. So the readiness line cannot end up inside a log line. Another writer would need the same guarantee.
        using var logOutput = new LogOutput(Console.Out, TimeProvider.System, LogFlushLimit);
        using var loggerFactory = ConsoleLog.CreateFactory(logOutput, TimeProvider.System, logLevel);

        var logger = loggerFactory.CreateLogger(typeof(ServerCommand));

        EmulatorServer server;
        try
        {
            server = await EmulatorServer.StartAsync(
                CreateOptions(httpPort, memoryBudgetInBytes, tls, loggerFactory, logging =>
                {
                    // The console always has the log, whatever the file says.
                    if (logging.HasFlag(ConfigFileLogging.File))
                    {
                        AddLogFile(logOutput, logger, LogDirectory);
                    }
                }),
                shutdown.Token);
        }
        catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
        {
            // A signal arrived before the server was ready.
            return 0;
        }

        await using (server)
        {
            var (version, commit) = ServerVersion.Current;
            Started(logger, version, commit);

            // Tools read the log as soon as they see the readiness line, so what the server logged before it comes first.
            logOutput.FlushConsole(ReadyFlushLimit);

            // Not through the logger, so that no log setting can hide or change it. The console flushes every write.
            Console.Out.WriteLine(ReadinessLine);

            await Task.Delay(Timeout.Infinite, shutdown.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await server.StopAsync(ShutdownLimit);
        }

        return 0;

        void RequestShutdown(PosixSignalContext context)
        {
            // Stops the runtime from ending the process before the server has stopped.
            context.Cancel = true;
            shutdown.Cancel();
        }
    }

    /// <summary>How the container runs the emulator. Visible for tests.</summary>
    internal static EmulatorServerOptions CreateOptions(
        int httpPort, long? memoryBudgetInBytes, TlsSettings tls, ILoggerFactory loggerFactory, Action<ConfigFileLogging> loggingConfigured) =>
        new()
        {
            ListenAddress = IPAddress.IPv6Any,
            AmqpPort = EmulatorPorts.Amqp,
            HttpPort = httpPort,
            TlsPort = tls.Port,
            Tls = tls.Options,
            ConfigPath = ConfigPath,
            MemoryBudgetInBytes = memoryBudgetInBytes,
            TrimMemory = true,
            LoggerFactory = loggerFactory,
            LoggingConfigured = loggingConfigured,
        };

    /// <summary>Also writes the log to files in this directory, or logs a warning when that is not possible.</summary>
    internal static void AddLogFile(LogOutput output, ILogger logger, string directory)
    {
        try
        {
            output.AddFile(new RotatingLogFile(directory));
        }
        catch (Exception exception)
        {
            // The files are optional, so no failure may stop the server. Normal with a read-only file system, so without
            // the stack trace.
            LogFileFailed(logger, directory, exception.Message);
        }
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "The log is only on standard output, because no file can be written in {Directory}: {Reason}")]
    private static partial void LogFileFailed(ILogger logger, string directory, string reason);

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "This is Route127.Azure {Version}, commit {Commit}.")]
    private static partial void Started(ILogger logger, string version, string commit);
}
