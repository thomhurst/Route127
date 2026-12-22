using System.Net.Sockets;

namespace Route127.Bench.Common;

/// <summary>Tells a server without AMQP from one that has it and fails.</summary>
public static class AmqpHeader
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Sends the protocol header for SASL. An AMQP server answers with a header of its own, also when it refuses this
    /// one (AMQP 1.0, part 2, section 2.2). A server without AMQP refuses the connection, or accepts and closes it.
    /// </summary>
    public static async Task<bool> IsAnsweredAsync(string host, int port, CancellationToken cancellationToken)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Limit);
        try
        {
            using var client = new TcpClient(AddressFamily.InterNetwork);
            await client.ConnectAsync(host, port, limit.Token);
            var stream = client.GetStream();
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
            throw new TimeoutException($"{host}:{port} did not answer the AMQP protocol header within {Limit.TotalSeconds:0} seconds.");
        }
    }
}
