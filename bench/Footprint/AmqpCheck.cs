using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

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

    /// <summary>The SDK connects on first use, and asking for a batch is the cheapest use: it opens one link.</summary>
    public static async Task OpenLinkAsync(ServiceBusClient client, string queue, CancellationToken cancellationToken)
    {
        using var batch = await client.CreateSender(queue).CreateMessageBatchAsync(cancellationToken);
    }
}
