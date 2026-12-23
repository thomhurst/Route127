using System.Text.Json.Serialization;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

internal enum MemoryPhase
{
    Idle,
    Connections,
    Messages,
    Pause,
}

/// <summary>One memory reading. The values are null when the server lacks a feature that the reading needs.</summary>
/// <param name="LongestRequestMilliseconds">The longest request before the reading, when the phase makes requests.</param>
internal sealed record MemoryRow(
    string Name, long? RssBytes, long? CgroupBytes, string? Note, double? LongestRequestMilliseconds = null);

[JsonSerializable(typeof(List<MemoryRow>))]
[JsonSerializable(typeof(FootprintOptions))]
internal sealed partial class FootprintJson : JsonSerializerContext;

/// <summary>
/// Runs in a container that shares the process and network namespaces of the server. Its own memory is not part of the
/// readings, because it has its own cgroup.
/// </summary>
internal static class MemoryProbe
{
    public const string IdleRow = "memory-idle";

    /// <summary>The first process of a container has this number in the container's own namespace.</summary>
    public const int ServerProcessId = 1;

    public const string Host = "127.0.0.1";
    public const int AmqpPort = 5672;

    /// <summary>How long the next messages may take. Only to end a run that hangs, because a busy machine can be slow.</summary>
    private static readonly TimeSpan ReceiveLimit = TimeSpan.FromMinutes(5);

    private static ServiceBusClient CreateClient(FootprintOptions options) => options.Tls
        ? AmqpCheck.CreateTlsClient(Host, ServerContainer.TlsPort)
        : new ServiceBusClient(AmqpCheck.ConnectionString(Host, AmqpPort));

    public static async Task<List<MemoryRow>> RunAsync(MemoryPhase phase, FootprintOptions options, CancellationToken cancellationToken)
    {
        HealthProbe.WaitUntilReady(Host, HealthProbe.DefaultPort, HealthProbe.ReadyLimit, cancellationToken);

        if (phase == MemoryPhase.Idle)
        {
            return [await ReadAsync(IdleRow, options.Settle, cancellationToken)];
        }

        string[] amqpRows = phase switch
        {
            MemoryPhase.Connections => ["memory-connections"],
            MemoryPhase.Messages => ["memory-messages", "memory-drained"],
            _ => [PauseProbe.BeforeRow, PauseProbe.AfterRow],
        };
        if (await AmqpCheck.FindMissingFeatureAsync(Host, AmqpPort, options.Queue, cancellationToken) is { } note)
        {
            return [.. amqpRows.Select(row => new MemoryRow(row, null, null, note))];
        }

        // From here on the server has the feature, so an error is a defect and ends the run.
        return phase switch
        {
            MemoryPhase.Connections => [await MeasureConnectionsAsync(options, cancellationToken)],
            MemoryPhase.Messages => await MeasureMessagesAsync(options, cancellationToken),
            _ => await MeasurePauseAsync(options, cancellationToken),
        };
    }

    private static async Task<MemoryRow> ReadAsync(string name, TimeSpan settle, CancellationToken cancellationToken)
    {
        await Task.Delay(settle, cancellationToken);
        var reading = ProcFs.Read(ServerProcessId);
        return new MemoryRow(name, reading.RssBytes, reading.CgroupBytes, null);
    }

    private static async Task<MemoryRow> MeasureConnectionsAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        // Each client has a connection of its own.
        var clients = Enumerable.Range(0, options.Connections).Select(_ => CreateClient(options)).ToArray();
        try
        {
            await Parallel.ForEachAsync(
                clients,
                new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = cancellationToken },
                async (client, token) => await AmqpCheck.OpenLinkAsync(client, options.Queue, token));
            return await ReadAsync("memory-connections", options.Settle, cancellationToken);
        }
        finally
        {
            await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
        }
    }

    private static async Task<List<MemoryRow>> MeasureMessagesAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        await using var client = CreateClient(options);
        await SendAsync(client, options, cancellationToken);
        var held = await ReadAsync("memory-messages", options.Settle, cancellationToken);
        await ReceiveAsync(client, options.Queue, options.Messages, cancellationToken);
        return [held, await ReadAsync("memory-drained", options.DrainSettle, cancellationToken)];
    }

    private static async Task<List<MemoryRow>> MeasurePauseAsync(FootprintOptions options, CancellationToken cancellationToken)
    {
        await using var client = CreateClient(options);
        await SendAsync(client, options, cancellationToken);
        await ReceiveAsync(client, options.Queue, options.Messages - options.KeptMessages, cancellationToken);
        var before = await ReadAsync(PauseProbe.BeforeRow, TimeSpan.Zero, cancellationToken);
        var longest = await PauseProbe.FindLongestRequestAsync(Host, options.DrainSettle, cancellationToken);
        var after = await ReadAsync(PauseProbe.AfterRow, TimeSpan.Zero, cancellationToken);
        return [before, after with { LongestRequestMilliseconds = longest.TotalMilliseconds }];
    }

    private static async Task SendAsync(ServiceBusClient client, FootprintOptions options, CancellationToken cancellationToken)
    {
        await using var sender = client.CreateSender(options.Queue);
        var body = new byte[options.MessageBytes];
        Random.Shared.NextBytes(body);
        await Parallel.ForEachAsync(
            Enumerable.Range(0, options.Messages),
            new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = cancellationToken },
            async (_, token) => await sender.SendMessageAsync(new ServiceBusMessage(body), token));
    }

    private static async Task ReceiveAsync(ServiceBusClient client, string queue, int count, CancellationToken cancellationToken)
    {
        await using var receiver = client.CreateReceiver(queue);
        var settled = 0;
        while (settled < count)
        {
            var messages = await receiver.ReceiveMessagesAsync(Math.Min(100, count - settled), ReceiveLimit, cancellationToken);
            if (messages.Count == 0)
            {
                throw new InvalidOperationException($"The server returned only {settled} of {count} messages.");
            }

            await Task.WhenAll(messages.Select(message => receiver.CompleteMessageAsync(message, cancellationToken)));
            settled += messages.Count;
        }
    }
}
