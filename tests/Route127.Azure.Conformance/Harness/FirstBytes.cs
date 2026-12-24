using System.Net;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
using Route127.Tests.Shared;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// For clients without the retries of an SDK. The server closes a connection whose first bytes take 10 seconds, or whose TLS
/// handshake does. A pause of the machine can cause that, so such a client then has to connect again.
/// </summary>
internal static class FirstBytes
{
    /// <summary>
    /// The server cannot have reached its limit in less time than this. A second less than the limit, for the difference between the
    /// clocks of the tests and the server.
    /// </summary>
    public static readonly TimeSpan CertainlyInTime = TimeSpan.FromSeconds(9);

    /// <summary>
    /// Connects again for as long as the server closes the connection so late that its limit can be the reason. The time starts before
    /// the client connects, so before that of the server. A connection that ends earlier has another reason, and is returned.
    /// </summary>
    /// <remarks>Only the time limit of the test ends this when every attempt is late.</remarks>
    /// <param name="attempt">
    /// Connects, sends the first bytes and waits for the answer. It must not do more, because a connection that ends after the answer
    /// is a defect of the server.
    /// </param>
    /// <param name="isClosed">Whether the server closed the connection of this attempt instead of answering.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="onLate">Called before each new attempt.</param>
    /// <param name="clock">Only the tests of this class use another one than the system clock.</param>
    public static async Task<T> RetryLateAsync<T>(
        Func<Task<T>> attempt, Func<T, bool> isClosed, CancellationToken cancellationToken, Action? onLate = null, TimeProvider? clock = null)
    {
        clock ??= TimeProvider.System;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var start = clock.GetTimestamp();
            var result = await attempt();
            if (!isClosed(result) || clock.GetElapsedTime(start) < CertainlyInTime)
            {
                return result;
            }

            onLate?.Invoke();
        }
    }

    /// <summary>Connects and sends bytes, and returns when the server has started to answer. The answer is still unread.</summary>
    /// <exception cref="ProtocolException">The server closed the connection instead, although the bytes were in time.</exception>
    public static async Task<TcpTransport> ConnectAsync(
        EndPoint endPoint, ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken, TimeProvider? clock = null) =>
        await RetryLateAsync(
            () => TryConnectAsync(endPoint, bytes, cancellationToken), transport => transport is null, cancellationToken, clock: clock)
        ?? throw new ProtocolException("The server closed the connection before it answered the first bytes.");

    private static async Task<TcpTransport?> TryConnectAsync(
        EndPoint endPoint, ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken)
    {
        var transport = await TcpTransport.ConnectAsync(endPoint, cancellationToken);
        var answered = false;
        try
        {
            await transport.Output.WriteAsync(bytes, cancellationToken);
            var result = await transport.Input.ReadAsync(cancellationToken).AsTask().WaitAsync(TestWait.Limit, cancellationToken);
            answered = !result.Buffer.IsEmpty;
            // Examines nothing, so the next read returns the same bytes at once.
            transport.Input.AdvanceTo(result.Buffer.Start);
            return answered ? transport : null;
        }
        catch (IOException)
        {
            // The server closed the connection before it had read everything.
            return null;
        }
        finally
        {
            if (!answered)
            {
                transport.Dispose();
            }
        }
    }
}
