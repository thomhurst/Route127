using System.Buffers;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Route127.Azure;

/// <summary>Lets one Kestrel endpoint serve AMQP and HTTP, by looking at the first bytes of each connection.</summary>
internal static partial class ProtocolDetection
{
    private const int AmqpPrefixLength = 4;
    private const byte TlsHandshake = 0x16;

    private static readonly TimeSpan TimeLimit = TimeSpan.FromSeconds(10);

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
    public static ListenOptions UseRoute127ProtocolDetection(this ListenOptions listener, ConnectionDelegate amqp, TimeProvider connectionTime)
    {
        var logger = listener.ApplicationServices.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(ProtocolDetection));

        listener.Use(http => connection => HandleAsync(connection, amqp, http, connectionTime, logger));
        return listener;
    }

    private static async Task HandleAsync(ConnectionContext connection, ConnectionDelegate amqp, ConnectionDelegate http, TimeProvider connectionTime, ILogger logger)
    {
        // Kestrel closes the connection when this method returns.
        switch (await DetectAsync(connection, connectionTime, logger).ConfigureAwait(false))
        {
            case Protocol.Amqp:
                await amqp(connection).ConfigureAwait(false);
                break;
            case Protocol.Http:
                await http(connection).ConfigureAwait(false);
                break;
        }
    }

    private static async ValueTask<Protocol> DetectAsync(ConnectionContext connection, TimeProvider connectionTime, ILogger logger)
    {
        var input = connection.Transport.Input;
        using var stopWaiting = new CancellationTokenSource(TimeLimit, connectionTime);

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
                    LogUnknownProtocol(logger, connection.ConnectionId, firstByte);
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

    private static void LogUnknownProtocol(ILogger logger, string connectionId, byte firstByte)
    {
        if (firstByte == TlsHandshake)
        {
            LogTlsClient(logger, connectionId);
        }
        else
        {
            LogUnknownFirstByte(logger, connectionId, firstByte);
        }
    }

    [LoggerMessage(EventId = 3, Level = LogLevel.Debug, Message = "Closed connection {ConnectionId}: the client started a TLS handshake, but this endpoint expects AMQP or HTTP without TLS.")]
    private static partial void LogTlsClient(ILogger logger, string connectionId);

    [LoggerMessage(EventId = 4, Level = LogLevel.Debug, Message = "Closed connection {ConnectionId}: first byte 0x{FirstByte:X2} is neither AMQP nor HTTP.")]
    private static partial void LogUnknownFirstByte(ILogger logger, string connectionId, byte firstByte);
}
