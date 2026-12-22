using System.Text.Json.Serialization;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

internal enum MemoryPhase
{
    Connections,
    Messages,
}

/// <summary>One memory reading. The values are null when the server lacks a feature that the reading needs.</summary>
internal sealed record MemoryRow(string Name, long? RssBytes, long? CgroupBytes, string? Note);

[JsonSerializable(typeof(List<MemoryRow>))]
[JsonSerializable(typeof(FootprintOptions))]
internal sealed partial class FootprintJson : JsonSerializerContext;

/// <summary>
/// Runs in a container that shares the process and network namespaces of the server. Its own memory is not part of the
/// readings, because it has its own cgroup.
/// </summary>
internal static class MemoryProbe
{
    /// <summary>The first process of a container has this number in the container's own namespace.</summary>
    private const int ServerProcessId = 1;

    private const string ConnectionString =
        "Endpoint=sb://127.0.0.1;SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true";

    public static async Task<List<MemoryRow>> RunAsync(MemoryPhase phase, FootprintOptions options, CancellationToken cancellationToken)
    {
        HealthProbe.WaitUntilReady("127.0.0.1", HealthProbe.DefaultPort, TimeSpan.FromSeconds(30), cancellationToken);

        var rows = new List<MemoryRow>();
        if (phase == MemoryPhase.Connections)
        {
            rows.Add(await ReadAsync("memory-idle", options.Settle, cancellationToken));
        }

        string[] amqpRows = phase == MemoryPhase.Connections ? ["memory-connections"] : ["memory-messages", "memory-drained"];
        try
        {
            await CheckAmqpAsync(options, cancellationToken);
        }
        catch (Exception exception) when (exception is ServiceBusException or UnauthorizedAccessException or NotSupportedException)
        {
            var note = $"Needs AMQP and the queue {options.Queue}: {exception.Message.ReplaceLineEndings(" ")}";
            rows.AddRange(amqpRows.Select(row => new MemoryRow(row, null, null, note)));
            return rows;
        }

        // From here on the server has the feature, so an error is a defect and ends the run.
        rows.AddRange(phase == MemoryPhase.Connections
            ? [await MeasureConnectionsAsync(options, cancellationToken)]
            : await MeasureMessagesAsync(options, cancellationToken));
        return rows;
    }

    private static async Task<MemoryRow> ReadAsync(string name, TimeSpan settle, CancellationToken cancellationToken)
    {
        await Task.Delay(settle, cancellationToken);
        var reading = ProcFs.Read(ServerProcessId);
        return new MemoryRow(name, reading.RssBytes, reading.CgroupBytes, null);
    }

    private static async Task CheckAmqpAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        await using var client = new ServiceBusClient(ConnectionString, new ServiceBusClientOptions
        {
            RetryOptions = { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
        });
        await OpenLinkAsync(client, options.Queue, cancellationToken);
    }

    /// <summary>The SDK connects on first use, and asking for a batch is the cheapest use: it opens one link.</summary>
    private static async Task OpenLinkAsync(ServiceBusClient client, string queue, CancellationToken cancellationToken)
    {
        using var batch = await client.CreateSender(queue).CreateMessageBatchAsync(cancellationToken);
    }

    private static async Task<MemoryRow> MeasureConnectionsAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        // Each client has a connection of its own.
        var clients = Enumerable.Range(0, options.Connections).Select(_ => new ServiceBusClient(ConnectionString)).ToArray();
        try
        {
            await Parallel.ForEachAsync(
                clients,
                new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = cancellationToken },
                async (client, token) => await OpenLinkAsync(client, options.Queue, token));
            return await ReadAsync("memory-connections", options.Settle, cancellationToken);
        }
        finally
        {
            await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
        }
    }

    private static async Task<List<MemoryRow>> MeasureMessagesAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        await using var client = new ServiceBusClient(ConnectionString);
        await using var sender = client.CreateSender(options.Queue);
        var body = new byte[options.MessageBytes];
        Random.Shared.NextBytes(body);
        await Parallel.ForEachAsync(
            Enumerable.Range(0, options.Messages),
            new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = cancellationToken },
            async (_, token) => await sender.SendMessageAsync(new ServiceBusMessage(body), token));
        var held = await ReadAsync("memory-messages", options.Settle, cancellationToken);

        await using var receiver = client.CreateReceiver(options.Queue);
        var settled = 0;
        while (settled < options.Messages)
        {
            var messages = await receiver.ReceiveMessagesAsync(100, TimeSpan.FromSeconds(10), cancellationToken);
            if (messages.Count == 0)
            {
                throw new InvalidOperationException($"The server returned only {settled} of {options.Messages} messages.");
            }

            await Task.WhenAll(messages.Select(message => receiver.CompleteMessageAsync(message, cancellationToken)));
            settled += messages.Count;
        }

        return [held, await ReadAsync("memory-drained", options.DrainSettle, cancellationToken)];
    }
}
