using System.Diagnostics.Metrics;
using Azure.Messaging.ServiceBus;
using Route127.Amqp.Server;
using Route127.Amqp.Server.Tests;
using Route127.Azure.Protocol;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests;

/// <summary>The metrics of a server that the .NET SDK uses.</summary>
public class MetricsTests
{
    private const string ConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [
              {
                "Name": "sbemulatorns",
                "Queues": [{ "Name": "queue", "Properties": {} }, { "Name": "sessions", "Properties": { "RequiresSession": true } }],
                "Topics": [{ "Name": "topic", "Properties": {}, "Subscriptions": [{ "Name": "sub", "Properties": {} }] }]
              }
            ]
          }
        }
        """;

    private const string NoMessages = """
        route127.entity.messages{entity=queue,state=active}=0
        route127.entity.messages{entity=queue,state=deadletter}=0
        route127.entity.messages{entity=queue,state=deferred}=0
        route127.entity.messages{entity=queue,state=scheduled}=0
        route127.entity.messages{entity=sessions,state=active}=0
        route127.entity.messages{entity=sessions,state=deadletter}=0
        route127.entity.messages{entity=sessions,state=deferred}=0
        route127.entity.messages{entity=sessions,state=scheduled}=0
        route127.entity.messages{entity=topic,state=active}=0
        route127.entity.messages{entity=topic,state=deadletter}=0
        route127.entity.messages{entity=topic,state=deferred}=0
        route127.entity.messages{entity=topic,state=scheduled}=0
        route127.entity.messages{entity=topic/Subscriptions/sub,state=active}=0
        route127.entity.messages{entity=topic/Subscriptions/sub,state=deadletter}=0
        route127.entity.messages{entity=topic/Subscriptions/sub,state=deferred}=0
        route127.entity.messages{entity=topic/Subscriptions/sub,state=scheduled}=0
        """;

    // Only stops a broken test from hanging.
    private static TimeSpan ReceiveLimit => TestWait.Limit;

    [Test]
    public async Task All_instruments_have_their_type_and_unit()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var recorder = new MeterRecorder(server.Metrics.Meter);

        var instruments = recorder.Instruments.Values
            .Select(instrument => $"{instrument.Name} {(instrument is Counter<long> ? "counter" : instrument is ObservableGauge<long> ? "gauge" : "?")} {instrument.Unit}")
            .Order(StringComparer.Ordinal);

        await Assert.That(string.Join('\n', instruments)).IsEqualTo("""
            route127.amqp_sessions.active gauge {session}
            route127.connections.active gauge {connection}
            route127.entity.messages gauge {message}
            route127.links.active gauge {link}
            route127.memory.limit gauge By
            route127.memory.used gauge By
            route127.messages.delivered counter {message}
            route127.messages.expired counter {message}
            route127.messages.received counter {message}
            route127.messages.rejected counter {message}
            route127.messages.settled counter {message}
            """.ReplaceLineEndings("\n"));
        await Assert.That(server.Metrics.Meter.Name).IsEqualTo("Route127.Azure");
    }

    [Test]
    public async Task Counts_what_a_client_sends_receives_and_settles(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(cancellationToken);
        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using (var client = CreateClient(server))
        {
            await using var sender = client.CreateSender("queue");
            await sender.SendMessageAsync(new ServiceBusMessage("1"), cancellationToken);
            await sender.SendMessagesAsync([new("2"), new("3"), new("4")], cancellationToken);
            await sender.ScheduleMessageAsync(new ServiceBusMessage("5"), DateTimeOffset.UtcNow.AddDays(1), cancellationToken);
            await using var receiver = client.CreateReceiver("queue");
            await receiver.CompleteMessageAsync(await ReceiveAsync(receiver, cancellationToken), cancellationToken);
            await receiver.DeadLetterMessageAsync(await ReceiveAsync(receiver, cancellationToken), cancellationToken: cancellationToken);
            var deferred = await ReceiveAsync(receiver, cancellationToken);
            await receiver.DeferMessageAsync(deferred, cancellationToken: cancellationToken);
            await receiver.AbandonMessageAsync(await ReceiveAsync(receiver, cancellationToken), cancellationToken: cancellationToken);

            await Assert.That(recorder.ReadGauges("route127.entity.messages{entity=queue")).IsEqualTo("""
                route127.entity.messages{entity=queue,state=active}=1
                route127.entity.messages{entity=queue,state=deadletter}=1
                route127.entity.messages{entity=queue,state=deferred}=1
                route127.entity.messages{entity=queue,state=scheduled}=1
                """.ReplaceLineEndings("\n"));
            await Assert.That(recorder.ReadGauges("route127.connections")).IsEqualTo("route127.connections.active=1");

            await Assert.That(server.Amqp.SessionCount).IsGreaterThan(1);

            // The link for scheduling also has a pair of links to $management, and each connection one to $cbs.
            await Assert.That(server.Amqp.GetLinkCount(LinkDirection.Incoming)).IsGreaterThan(1);

            // Fetched and settled through $management.
            var fetched = await receiver.ReceiveDeferredMessageAsync(deferred.SequenceNumber, cancellationToken);
            await receiver.CompleteMessageAsync(fetched, cancellationToken);

            await using var deleter = client.CreateReceiver("queue", new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
            await ReceiveAsync(deleter, cancellationToken);
            await using var deadLetters = client.CreateReceiver("queue", new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            await deadLetters.CompleteMessageAsync(await ReceiveAsync(deadLetters, cancellationToken), cancellationToken);
        }

        await Assert.That(recorder.Counters).IsEqualTo("""
            route127.messages.delivered{entity=queue}=7
            route127.messages.received{entity=queue}=5
            route127.messages.settled{entity=queue,outcome=abandon}=1
            route127.messages.settled{entity=queue,outcome=complete}=3
            route127.messages.settled{entity=queue,outcome=deadletter}=1
            route127.messages.settled{entity=queue,outcome=defer}=1
            """.ReplaceLineEndings("\n"));
        await Assert.That(recorder.ReadGauges("route127.entity.messages{entity=queue,state=scheduled}"))
            .IsEqualTo("route127.entity.messages{entity=queue,state=scheduled}=1");
    }

    [Test]
    public async Task Gauges_return_to_zero_when_the_server_is_empty_again(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(cancellationToken);
        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using (var client = CreateClient(server))
        {
            await using var topic = client.CreateSender("topic");
            await topic.SendMessageAsync(new ServiceBusMessage("1"), cancellationToken);
            await using var sessions = client.CreateSender("sessions");
            await sessions.SendMessageAsync(new ServiceBusMessage("2") { SessionId = "a" }, cancellationToken);

            await using var subscription = client.CreateReceiver("topic", "sub");
            await subscription.CompleteMessageAsync(await ReceiveAsync(subscription, cancellationToken), cancellationToken);
            await using var session = await client.AcceptNextSessionAsync("sessions", cancellationToken: cancellationToken);
            await session.CompleteMessageAsync(await ReceiveAsync(session, cancellationToken), cancellationToken);
        }

        // The server notices the end of the connection a little later than the client.
        await Eventually.IsTrueAsync(() => server.Amqp.ConnectionCount == 0);
        await Assert.That(recorder.ReadGauges("route127.entity.messages")).IsEqualTo(NoMessages.ReplaceLineEndings("\n"));
        await Assert.That(recorder.ReadGauges("route127.links")).IsEqualTo("route127.links.active{role=receiver}=0\nroute127.links.active{role=sender}=0");
        await Assert.That(recorder.ReadGauges("route127.amqp_sessions")).IsEqualTo("route127.amqp_sessions.active=0");
        await Assert.That(recorder.ReadGauges("route127.memory.used")).IsEqualTo("route127.memory.used=0");
        await Assert.That(recorder.Counters).IsEqualTo("""
            route127.messages.delivered{entity=sessions}=1
            route127.messages.delivered{entity=topic/Subscriptions/sub}=1
            route127.messages.received{entity=sessions}=1
            route127.messages.received{entity=topic}=1
            route127.messages.settled{entity=sessions,outcome=complete}=1
            route127.messages.settled{entity=topic/Subscriptions/sub,outcome=complete}=1
            """.ReplaceLineEndings("\n"));
    }

    [Test]
    public async Task An_entity_named_other_is_apart_from_the_entities_without_a_name(CancellationToken cancellationToken)
    {
        const string Config = """
            {
              "UserConfig": {
                "Namespaces": [
                  {
                    "Name": "sbemulatorns",
                    "Queues": [{ "Name": "other", "Properties": {} }, { "Name": "late-1", "Properties": {} }, { "Name": "late-2", "Properties": {} }]
                  }
                ]
              }
            }
            """;
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = Config }, cancellationToken);
        server.Metrics.Messages.GetEntityName("other");
        for (var i = 1; i < MessageMetrics.MaxNamedEntities; i++)
        {
            server.Metrics.Messages.GetEntityName($"used-{i}");
        }

        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using var client = CreateClient(server);
        foreach (var queue in (string[])["other", "late-1", "late-2"])
        {
            await client.CreateSender(queue).SendMessageAsync(new ServiceBusMessage(), cancellationToken);
        }

        await Assert.That(recorder.ReadGauges("route127.entity.messages")).IsEqualTo("""
            route127.entity.messages{entity=$other,state=active}=2
            route127.entity.messages{entity=$other,state=deadletter}=0
            route127.entity.messages{entity=$other,state=deferred}=0
            route127.entity.messages{entity=$other,state=scheduled}=0
            route127.entity.messages{entity=other,state=active}=1
            route127.entity.messages{entity=other,state=deadletter}=0
            route127.entity.messages{entity=other,state=deferred}=0
            route127.entity.messages{entity=other,state=scheduled}=0
            """.ReplaceLineEndings("\n"));
        await Assert.That(recorder.Counters).IsEqualTo(
            "route127.messages.received{entity=$other}=2\nroute127.messages.received{entity=other}=1");
    }

    [Test]
    [Arguments(1_000)]
    [Arguments(200 * 1024)]
    public async Task Counts_a_message_that_the_memory_budget_refuses(int size, CancellationToken cancellationToken)
    {
        // The large one arrives in several frames, so the AMQP engine refuses it. The broker refuses the small one. Each would fit alone.
        const int Budget = 1024 * 1024;
        await using var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { ConfigJson = ConfigJson, MemoryBudgetInBytes = Budget }, cancellationToken);
        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using var client = CreateClient(server);
        await using var sender = client.CreateSender("queue");
        ((Broker.Broker)server.Broker).Memory.Add(Budget);

        // Without an assertion that it throws: the client reports a refused message as sent when the answer arrives before its sending
        // thread continues. The server has counted the message before it answers, and one that it stored would be in the counters.
        // https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
        // https://github.com/thomhurst/Route127/issues/275
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage(new byte[size]), cancellationToken);
        }
        catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.ServiceBusy)
        {
        }

        await Assert.That(recorder.Counters).IsEqualTo("route127.messages.rejected{entity=queue,reason=server_busy}=1");
        await Assert.That(recorder.ReadGauges("route127.memory.limit")).IsEqualTo($"route127.memory.limit={Budget}");
    }

    [Test]
    public async Task Counts_a_message_that_is_larger_than_the_memory_budget_as_too_large(CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { ConfigJson = ConfigJson, MemoryBudgetInBytes = 100 }, cancellationToken);
        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using var client = CreateClient(server);
        await using var sender = client.CreateSender("queue");

        // Without an assertion that it throws, for the same reason as above.
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage(new byte[200 * 1024]), cancellationToken);
        }
        catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.MessageSizeExceeded)
        {
        }

        await Assert.That(recorder.Counters).IsEqualTo("route127.messages.rejected{entity=queue,reason=message_too_large}=1");
    }

    [Test]
    public async Task Counts_expired_messages(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(cancellationToken);
        using var recorder = new MeterRecorder(server.Metrics.Meter);
        await using var client = CreateClient(server);
        await client.CreateSender("topic").SendMessageAsync(
            new ServiceBusMessage { TimeToLive = TimeSpan.FromMilliseconds(1) }, cancellationToken);

        var receive = client.CreateReceiver("topic", "sub").ReceiveMessageAsync(ReceiveLimit, cancellationToken);

        await Eventually.IsTrueAsync(() => recorder.Counters.Contains("route127.messages.expired{entity=topic/Subscriptions/sub}=1", StringComparison.Ordinal));
        await client.CreateSender("topic").SendMessageAsync(new ServiceBusMessage("last"), cancellationToken);
        await Assert.That((await receive).Body.ToString()).IsEqualTo("last");
    }

    [Test]
    public async Task Two_servers_have_their_own_values_and_ids(CancellationToken cancellationToken)
    {
        await using var first = await StartAsync(cancellationToken);
        await using var second = await StartAsync(cancellationToken);
        using var firstRecorder = new MeterRecorder(first.Metrics.Meter);
        using var secondRecorder = new MeterRecorder(second.Metrics.Meter);
        await using var client = CreateClient(first);

        await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage(), cancellationToken);

        await Assert.That(firstRecorder.Counters).IsEqualTo("route127.messages.received{entity=queue}=1");
        await Assert.That(secondRecorder.Counters).IsEqualTo("");
        await Assert.That(firstRecorder.ReadGauges("route127.connections")).IsEqualTo("route127.connections.active=1");
        await Assert.That(secondRecorder.ReadGauges("route127.connections")).IsEqualTo("route127.connections.active=0");
        await Assert.That(first.Metrics.Meter.Tags!.Single().Key).IsEqualTo("route127.broker.id");
        await Assert.That(first.Metrics.Meter.Tags!.Single().Value).IsNotEqualTo(second.Metrics.Meter.Tags!.Single().Value);
    }

    [Test]
    public async Task The_instruments_end_with_the_server()
    {
        var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var recorder = new MeterRecorder(server.Metrics.Meter);

        await server.DisposeAsync();

        await Assert.That(recorder.Instruments).IsEmpty();
    }

    private static Task<EmulatorServer> StartAsync(CancellationToken cancellationToken) =>
        EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson }, cancellationToken);

    private static async Task<ServiceBusReceivedMessage> ReceiveAsync(ServiceBusReceiver receiver, CancellationToken cancellationToken) =>
        await receiver.ReceiveMessageAsync(ReceiveLimit, cancellationToken) ?? throw new TimeoutException("There was no message.");

    private static ServiceBusClient CreateClient(EmulatorServer server) => new(
        $"Endpoint=sb://localhost:{server.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0 } });
}
