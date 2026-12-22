using System.Net.Sockets;
using Azure.Messaging.ServiceBus;

namespace Route127.Bench.Footprint;

/// <summary>
/// Tells a server that lacks a feature, which gives a null reading, from a server that has it and fails, which must
/// end the run.
/// </summary>
internal static class AmqpCheck
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    /// <summary>Returns why the server cannot hold connections and messages, or null when it can.</summary>
    public static async Task<string?> FindMissingFeatureAsync(string host, int port, string queue, CancellationToken cancellationToken)
    {
        if (!await SpeaksAmqpAsync(host, port, cancellationToken))
        {
            return $"Needs AMQP: nothing speaks it on port {port}.";
        }

        await using var client = new ServiceBusClient(ConnectionString(host, port), new ServiceBusClientOptions
        {
            RetryOptions = { MaxRetries = 0, TryTimeout = Limit },
        });
        try
        {
            await OpenLinkAsync(client, queue, cancellationToken);
            return null;
        }
        catch (Exception exception) when (exception is NotSupportedException or ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound })
        {
            return $"Needs AMQP and the queue {queue}: {exception.Message.ReplaceLineEndings(" ")}";
        }
    }

    public static string ConnectionString(string host, int port) =>
        $"Endpoint=sb://{host}:{port};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true";

    /// <summary>The SDK connects on first use, and asking for a batch is the cheapest use: it opens one link.</summary>
    public static async Task OpenLinkAsync(ServiceBusClient client, string queue, CancellationToken cancellationToken)
    {
        using var batch = await client.CreateSender(queue).CreateMessageBatchAsync(cancellationToken);
    }

    /// <summary>
    /// Sends the protocol header for SASL. An AMQP server answers with a header of its own, also when it refuses this
    /// one (AMQP 1.0, part 2, section 2.2). A server without AMQP refuses the connection, or accepts and closes it.
    /// </summary>
    private static async Task<bool> SpeaksAmqpAsync(string host, int port, CancellationToken cancellationToken)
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
