using System.Net.Sockets;

namespace Route127.Bench.Common;

/// <summary>Tells a server without AMQP from one that has it and fails.</summary>
public static class AmqpHeader
{
    /// <summary>Only to end a run that hangs, because a busy machine can be slow.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Sends the protocol header for SASL. An AMQP server answers with a header of its own, also when it refuses this
    /// one (AMQP 1.0, part 2, section 2.2). A server without AMQP refuses the connection, or accepts and closes it.
    /// </summary>
    public static Task<bool> IsAnsweredAsync(string host, int port, CancellationToken cancellationToken) =>
        IsAnsweredAsync($"{host}:{port}", token => ConnectAsync(host, port, token), Limit, cancellationToken);

    /// <summary>Lets a test decide how the connection behaves.</summary>
    internal static async Task<bool> IsAnsweredAsync(
        string endpoint, Func<CancellationToken, Task<Stream>> connect, TimeSpan timeout, CancellationToken cancellationToken)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(timeout);
        var isConnected = false;
        try
        {
            await using var stream = await connect(limit.Token);
            isConnected = true;
            await stream.WriteAsync("AMQP\u0003\u0001\0\0"u8.ToArray(), limit.Token);
            var answer = new byte[4];
            return await stream.ReadAtLeastAsync(answer, answer.Length, throwOnEndOfStream: false, limit.Token) == answer.Length
                && answer.AsSpan().SequenceEqual("AMQP"u8);
        }
        catch (Exception exception) when (exception is SocketException or IOException)
        {
            return false;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            var problem = isConnected
                ? "accepted the connection, but did not answer the AMQP protocol header"
                : "did not accept or refuse the connection";
            throw new TimeoutException($"{endpoint} {problem} within {timeout.TotalSeconds} seconds.");
        }
    }

    private static async Task<Stream> ConnectAsync(string host, int port, CancellationToken cancellationToken)
    {
        var client = new TcpClient(AddressFamily.InterNetwork);
        try
        {
            await client.ConnectAsync(host, port, cancellationToken);

            // The stream owns the connection.
            return client.GetStream();
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }
}
