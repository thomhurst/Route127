using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>
/// Tells a server that lacks a feature, which gives a null reading, from a server that has it and fails, which must
/// end the run.
/// </summary>
internal static class AmqpCheck
{
    /// <summary>Only to end a run that hangs, because a busy machine can be slow.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(5);

    /// <summary>Returns why the server cannot hold connections and messages, or null when it can.</summary>
    public static async Task<string?> FindMissingFeatureAsync(string host, int port, string queue, CancellationToken cancellationToken)
    {
        if (!await AmqpHeader.IsAnsweredAsync(host, port, cancellationToken))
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

    /// <summary>
    /// Creates a client that uses TLS and accepts every certificate. The SDK does not use TLS with
    /// <c>UseDevelopmentEmulator=true</c>, and ignores the port of the connection string without it.
    /// </summary>
    public static ServiceBusClient CreateTlsClient(string host, int port) => new(
        $"Endpoint=sb://{host};SharedAccessKeyName=bench;SharedAccessKey=bench",
        new ServiceBusClientOptions
        {
            CustomEndpointAddress = new Uri($"sb://{host}:{port}"),
            CertificateValidationCallback = (_, _, _, _) => true,
        });

    /// <summary>The SDK connects on first use, and asking for a batch is the cheapest use: it opens one link.</summary>
    public static async Task OpenLinkAsync(ServiceBusClient client, string queue, CancellationToken cancellationToken)
    {
        using var batch = await client.CreateSender(queue).CreateMessageBatchAsync(cancellationToken);
    }
}
