using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Docker.DotNet.Models;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>Faults that a test cannot cause in the shared broker, because they affect all its clients or its memory.</summary>
[Category("Container")]
public sealed class ContainerFaultTests
{
    [Test]
    public async Task Processor_resumes_after_a_restart(CancellationToken ct)
    {
        await using var server = await StartedServer.CreateAsync(ct);
        await using var proxied = server.Container.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var processor = proxied.Client.CreateProcessor("queue", new ServiceBusProcessorOptions { AutoCompleteMessages = false });
        var errors = new ProcessorErrors(exception => exception is ServiceBusException { IsTransient: true });
        var received = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            // Before the test goes on, because a fault during the completion would lose its answer.
            await args.CompleteMessageAsync(args.Message, ct);
            received.Enqueue(args.Message.Body.ToString());
        };
        await processor.StartProcessingAsync(ct);
        await server.SendAsync("queue", "before", ct);
        await server.SendAsync("other", "lost", ct);
        await RecoveryExtensions.UntilAsync(() => received.Contains("before"), ct);

        await server.RestartAsync(proxied.Proxy, ct);

        // The entities are back, and the messages are not.
        await using (var direct = server.CreateClient())
        {
            await using var receiver = direct.CreateReceiver("other");
            await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        }

        await server.SendAsync("queue", "after", ct);
        await RecoveryExtensions.UntilAsync(() => received.Contains("after"), ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    [Test]
    public async Task Session_processor_resumes_after_a_restart(CancellationToken ct)
    {
        await using var server = await StartedServer.CreateAsync(ct);
        await using var proxied = server.Container.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var processor = proxied.Client.CreateSessionProcessor(
            "session-queue", new ServiceBusSessionProcessorOptions { MaxConcurrentSessions = 1, AutoCompleteMessages = false });
        var errors = new ProcessorErrors(exception =>
            RecoveryExtensions.IsSessionLost(exception) || exception is ServiceBusException { IsTransient: true });
        var received = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            // Before the test goes on, because a fault during the completion would lose its answer.
            await args.CompleteMessageAsync(args.Message, ct);
            received.Enqueue(args.Message.Body.ToString());
        };
        await processor.StartProcessingAsync(ct);
        await server.SendAsync("session-queue", "before", ct);
        await RecoveryExtensions.UntilAsync(() => received.Contains("before"), ct);

        await server.RestartAsync(proxied.Proxy, ct);

        await server.SendAsync("session-queue", "after", ct);
        await RecoveryExtensions.UntilAsync(() => received.Contains("after"), ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    [Test]
    public async Task Two_hundred_resets_leave_nothing_behind(CancellationToken ct)
    {
        const int Resets = 200;
        const int WarmUp = 50;
        await using var server = await StartedServer.CreateAsync(ct);
        await using var proxied = server.Container.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var sender = proxied.Client.CreateSender("queue");
        // The link asks for more messages than there are, so each reset also interrupts a waiting receiver.
        await using var receiver = proxied.Client.CreateReceiver(
            "queue", new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete, PrefetchCount = 10 });

        await ResetAsync(WarmUp);
        var before = await ReadMemoryAsync(server.Container.Id, ct);
        await ResetAsync(Resets);
        var after = await ReadMemoryAsync(server.Container.Id, ct);

        await Assert.That(proxied.Proxy.AcceptedConnections).IsGreaterThanOrEqualTo(WarmUp + Resets);
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
        await Assert.That(ServerLog.ReadConnections(await server.Container.GetLogAsync(cancellationToken: ct)).Count(connection => connection.IsHeld)).IsEqualTo(0);
        await Assert.That(after - before).IsLessThan(8 * 1024 * 1024)
            .Because($"the server used {before} bytes after {WarmUp} resets, and {after} bytes after {Resets} more");

        async Task ResetAsync(int count)
        {
            for (var i = 0; i < count; i++)
            {
                var connections = proxied.Proxy.AcceptedConnections;
                proxied.Proxy.Reset();
                await sender.SendMessageAsync(new ServiceBusMessage("body"), ct);
                await receiver.ReceiveManyAsync(1, ct);
                await proxied.WaitForReconnectAsync(connections, ct);
            }
        }
    }

    /// <summary>Reads the memory of the container without the file cache, as <c>docker stats</c> does.</summary>
    private static async Task<long> ReadMemoryAsync(string id, CancellationToken cancellationToken)
    {
        using var docker = Route127Image.CreateDockerClient();
        var result = new TaskCompletionSource<ContainerStatsResponse>(TaskCreationOptions.RunContinuationsAsynchronously);
        await docker.Containers.GetContainerStatsAsync(
            id,
            new ContainerStatsParameters { Stream = false, OneShot = true },
            new SynchronousProgress(result),
            cancellationToken);
        await Eventually.CompletesAsync(result.Task, cancellationToken, taskText: "the memory statistics of Docker");
        var memory = (await result.Task).MemoryStats;
        return (long)(memory!.Usage!.Value - (memory.Stats is { } stats && stats.TryGetValue("inactive_file", out var cache) ? cache : 0));
    }

    private sealed class SynchronousProgress(TaskCompletionSource<ContainerStatsResponse> result) : IProgress<ContainerStatsResponse>
    {
        public void Report(ContainerStatsResponse value) => result.TrySetResult(value);
    }

    /// <summary>A server of its own. Its entities are in <c>Config.json</c>, so that they exist again after a restart.</summary>
    private sealed record StartedServer(Route127Container Container) : IAsyncDisposable
    {
        private const string Json = """
            {
              "UserConfig": {
                "Namespaces": [{
                  "Name": "sbemulatorns",
                  "Queues": [
                    { "Name": "queue" },
                    { "Name": "other" },
                    { "Name": "session-queue", "Properties": { "RequiresSession": true } }
                  ]
                }],
                "Logging": { "Type": "Console" }
              }
            }
            """;

        /// <summary>
        /// Restarts the server. Until it is back, the proxy refuses connections, so that the client sees the same with every
        /// Docker engine. Some accept a connection to a port although nothing listens on it in the container.
        /// </summary>
        public async Task RestartAsync(FaultProxy proxy, CancellationToken ct)
        {
            proxy.RefuseNew();
            await Container.RestartAsync(ct);
            proxy.AcceptNew();
        }

        public static async Task<StartedServer> CreateAsync(CancellationToken cancellationToken) =>
            new(await Route127Container.StartAsync(new() { ConfigJson = Json, CanRestart = true }, cancellationToken));

        public ServiceBusClient CreateClient() => new(Container.ConnectionString);

        public async Task SendAsync(string queue, string body, CancellationToken cancellationToken)
        {
            await using var client = CreateClient();
            await using var sender = client.CreateSender(queue);
            await sender.SendMessageAsync(new ServiceBusMessage(body) { SessionId = "session" }, cancellationToken);
        }

        public ValueTask DisposeAsync() => Container.DisposeAsync();
    }
}
