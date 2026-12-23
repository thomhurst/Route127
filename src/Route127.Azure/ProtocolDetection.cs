using System.Buffers;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure;

/// <summary>Lets one Kestrel endpoint serve AMQP and HTTP, by looking at the first bytes of each connection.</summary>
internal static partial class ProtocolDetection
{
    private const int AmqpPrefixLength = 4;
    private const byte TlsHandshake = 0x16;

    // Several, so that a second problem is visible soon after the first. Our own choice.
    private const int WarningsPerMinute = 10;

    /// <summary>How long a client has to send its first bytes, unless the server has another limit.</summary>
    public static readonly TimeSpan DefaultTimeLimit = TimeSpan.FromSeconds(10);

    private enum Protocol
    {
        Undecided,
        Amqp,
        Http,
        Unknown,
    }

    /// <summary>
    /// Sends AMQP connections to <paramref name="amqp"/> and HTTP connections to the rest of the pipeline, and closes
    /// all others. Both handlers read the connection from its first byte.
    /// </summary>
    /// <param name="listener">The endpoint. Middleware that decrypts the connection must be added before this call.</param>
    /// <param name="amqp">Handles an AMQP connection. The connection closes when its task ends.</param>
    /// <param name="connectionTime">The connection clock, not the broker clock. It limits the wait for the first bytes.</param>
    /// <param name="timeLimit">How long that wait can take.</param>
    public static ListenOptions UseRoute127ProtocolDetection(
        this ListenOptions listener, ConnectionDelegate amqp, TimeProvider connectionTime, TimeSpan timeLimit)
    {
        var logger = listener.ApplicationServices.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(ProtocolDetection));
        var warnings = new LogLimit(WarningsPerMinute);

        listener.Use(http => connection => HandleAsync(connection, amqp, http, connectionTime, timeLimit, logger, warnings));
        return listener;
    }

    private static async Task HandleAsync(
        ConnectionContext connection,
        ConnectionDelegate amqp,
        ConnectionDelegate http,
        TimeProvider connectionTime,
        TimeSpan timeLimit,
        ILogger logger,
        LogLimit warnings)
    {
        // Kestrel closes the connection when this method returns.
        switch (await DetectAsync(connection, connectionTime, timeLimit, logger, warnings).ConfigureAwait(false))
        {
            case Protocol.Amqp:
                await amqp(connection).ConfigureAwait(false);
                break;
            case Protocol.Http:
                await http(connection).ConfigureAwait(false);
                break;
        }
    }

    private static async ValueTask<Protocol> DetectAsync(
        ConnectionContext connection, TimeProvider connectionTime, TimeSpan timeLimit, ILogger logger, LogLimit warnings)
    {
        var input = connection.Transport.Input;
        using var stopWaiting = new CancellationTokenSource(timeLimit, connectionTime);

        // Without this, a silent connection would delay a graceful shutdown.
        var closeRequested = connection.Features.Get<IConnectionLifetimeNotificationFeature>()?.ConnectionClosedRequested ?? CancellationToken.None;
        using var closeRegistration = closeRequested.UnsafeRegister(static source => ((CancellationTokenSource)source!).Cancel(), stopWaiting);

        try
        {
            while (true)
            {
                // A token, not CancelPendingRead, because a late CancelPendingRead would cancel a read of the handler.
                var result = await input.ReadAsync(stopWaiting.Token).ConfigureAwait(false);
                var buffer = result.Buffer;
                var protocol = Detect(buffer, out var firstByte);

                if (protocol == Protocol.Undecided && !result.IsCompleted)
                {
                    // Marks the bytes as examined, so that the next read waits for more.
                    input.AdvanceTo(buffer.Start, buffer.End);
                    continue;
                }

                // Leaves the bytes unexamined, so that the first read of the handler returns them at once.
                input.AdvanceTo(buffer.Start);

                if (protocol == Protocol.Unknown)
                {
                    LogUnknownProtocol(logger, connection.ConnectionId, firstByte, connectionTime, warnings);
                }

                return protocol;
            }
        }
        catch (Exception exception) when (exception is OperationCanceledException or IOException)
        {
            // The time limit passed, the server is stopping, or the connection was lost.
            return Protocol.Undecided;
        }
    }

    private static Protocol Detect(in ReadOnlySequence<byte> buffer, out byte firstByte)
    {
        Span<byte> prefix = stackalloc byte[AmqpPrefixLength];
        var length = (int)Math.Min(buffer.Length, AmqpPrefixLength);
        buffer.Slice(0, length).CopyTo(prefix);
        firstByte = prefix[0];

        if ("AMQP"u8.StartsWith(prefix[..length]))
        {
            return length == AmqpPrefixLength ? Protocol.Amqp : Protocol.Undecided;
        }

        return firstByte is >= (byte)'A' and <= (byte)'Z' ? Protocol.Http : Protocol.Unknown;
    }

    private static void LogUnknownProtocol(
        ILogger logger, string connectionId, byte firstByte, TimeProvider connectionTime, LogLimit warnings)
    {
        if (!warnings.TryTake(connectionTime, out var unlogged))
        {
            LogWithoutWarning(logger, connectionId, firstByte);
        }
        else if (firstByte == TlsHandshake)
        {
            LogTlsClient(logger, connectionId, unlogged);
        }
        else
        {
            LogUnknownFirstByte(logger, connectionId, firstByte, unlogged);
        }
    }

    [LoggerMessage(EventId = 3, Level = LogLevel.Warning, Message = "Closed connection {ConnectionId}: the client started a TLS handshake, but this endpoint expects AMQP or HTTP without TLS. Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void LogTlsClient(ILogger logger, string connectionId, long unloggedWarnings);

    [LoggerMessage(EventId = 4, Level = LogLevel.Warning, Message = "Closed connection {ConnectionId}: first byte 0x{FirstByte:X2} is neither AMQP nor HTTP. Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void LogUnknownFirstByte(ILogger logger, string connectionId, byte firstByte, long unloggedWarnings);

    [LoggerMessage(EventId = 17, Level = LogLevel.Debug, Message = "Closed connection {ConnectionId}: first byte 0x{FirstByte:X2} is neither AMQP nor HTTP. There were too many of these for a warning.")]
    private static partial void LogWithoutWarning(ILogger logger, string connectionId, byte firstByte);
}
