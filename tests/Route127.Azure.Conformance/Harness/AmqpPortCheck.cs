using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Checks that an AMQP server answers on a port. Docker can publish a port that another application already uses on the
/// loopback address, and the clients then reach that application, although the container is healthy.
/// </summary>
internal static class AmqpPortCheck
{
    // The protocol header for SASL. A server answers a header with one of its own, also when it does not accept this one:
    // https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#section-version-negotiation
    private static readonly byte[] Header = [.. "AMQP"u8, 3, 1, 0, 0];

    /// <param name="endPoint">The port.</param>
    /// <param name="limit">Only for a check that hangs. A port that refuses or closes the connection in time fails at once.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="clock">Only the tests of this class use another one than the system clock.</param>
    /// <exception cref="AmqpPortException">The answer does not start with <c>AMQP</c>, or there is none within the limit.</exception>
    public static async Task RequireAsync(
        DnsEndPoint endPoint, TimeSpan limit, CancellationToken cancellationToken, TimeProvider? clock = null)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(limit);
        var answer = new byte[64];
        var length = 0;
        string? failure = null;
        try
        {
            // A connection that the server closes because the header was late does not show who has the port.
            await FirstBytes.RetryLateAsync(TryReadAnswerAsync, isAnswered => !isAnswered, timeout.Token, clock: clock);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            failure = FormattableString.Invariant($"no complete answer within {limit.TotalSeconds} seconds");
        }

        var received = answer.AsSpan(0, length);
        if (received.StartsWith("AMQP"u8))
        {
            return;
        }

        throw new AmqpPortException(
            $"{endPoint.Host}:{endPoint.Port} is the AMQP port of the server, but it did not answer with an AMQP header. "
            + $"Received: {(length == 0 ? "nothing" : $"\"{ToPrintable(received)}\"")}{(failure is null ? "" : $" ({failure})")}. "
            + "Another application on this machine can have the same port. Find it, or run the tests again to get other ports.");

        async Task<bool> TryReadAnswerAsync()
        {
            length = 0;
            failure = null;
            try
            {
                using var client = new TcpClient();
                await client.ConnectAsync(endPoint.Host, endPoint.Port, timeout.Token);
                var stream = client.GetStream();
                await stream.WriteAsync(Header, timeout.Token);
                while (length < 4 && await stream.ReadAsync(answer.AsMemory(length), timeout.Token) is > 0 and var count)
                {
                    length += count;
                }
            }
            catch (Exception exception) when (exception is SocketException or IOException)
            {
                failure = exception.Message;
            }

            return length > 0;
        }
    }

    private static string ToPrintable(ReadOnlySpan<byte> bytes)
    {
        var text = new StringBuilder();
        foreach (var value in bytes)
        {
            text.Append(value is >= 0x20 and < 0x7F ? ((char)value).ToString() : $"\\x{value:X2}");
        }

        return text.ToString();
    }
}

internal sealed class AmqpPortException(string message) : Exception(message);
