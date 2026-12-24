// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/client_test.go (TestNewClientWithWebsockets)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_message_amqp_over_websocket)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Collections.Concurrent;
using System.Net;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>The most used operations, over every transport. All other tests use TCP.</summary>
/// <remarks>
/// Scheduled messages are not here. <see cref="ScheduleTests"/> covers them over TCP.
/// </remarks>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class TransportTests(Route127Session broker)
{
    private static readonly ServiceBusReceiverOptions ReceiveAndDelete = new() { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete };

    public static IEnumerable<ClientRoute> Routes => Enum.GetValues<ClientRoute>();

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/client_test.go#L69-L101
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L2258-L2286
    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Queue_message(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClientFor(route);

        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("hello world"), ct);

        await using var receiver = client.CreateReceiver(scope["queue"], ReceiveAndDelete);
        await Assert.That((await receiver.ReceiveManyAsync(1, ct))[0].Body.ToString()).IsEqualTo("hello world");
        await Assert.That(await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct)).IsNull();
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Batch_is_received_and_completed(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClientFor(route);
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(100, ct);

        await using (var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 20 }))
        {
            // The client asks for more messages only when it has settled some.
            var received = new List<ServiceBusReceivedMessage>();
            while (received.Count < sent.Count)
            {
                var messages = await receiver.ReceiveMessagesAsync(20, cancellationToken: ct);
                await Task.WhenAll(messages.Select(message => receiver.CompleteMessageAsync(message, ct)));
                received.AddRange(messages);
            }

            await MessagingExtensions.AssertSameAsync(received, sent);
        }

        await Assert.That(await client.CreateReceiver(scope["queue"]).ReceiveMessageAsync(TimeSpan.FromSeconds(1), ct)).IsNull();
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Dead_lettered_message(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClientFor(route);
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });

        await receiver.DeadLetterMessageAsync((await receiver.ReceiveManyAsync(1, ct))[0], "reason", "description", ct);

        var deadLettered = await deadLetterReceiver.ReceiveManyAsync(1, ct);
        await MessagingExtensions.AssertSameAsync(deadLettered, sent);
        await Assert.That(deadLettered[0].DeadLetterReason).IsEqualTo("reason");
        await deadLetterReceiver.CompleteMessageAsync(deadLettered[0], ct);
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Session_with_state(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClientFor(route);
        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("hello") { SessionId = "session" }, ct);

        await using (var receiver = await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct))
        {
            await Assert.That(receiver.SessionId).IsEqualTo("session");
            var received = await receiver.ReceiveManyAsync(1, ct);
            await Assert.That(received[0].Body.ToString()).IsEqualTo("hello");
            await receiver.SetSessionStateAsync(new BinaryData("state"), ct);
            await receiver.CompleteMessageAsync(received[0], ct);
        }

        await using var next = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);
        await Assert.That((await next.GetSessionStateAsync(ct)).ToString()).IsEqualTo("state");
        await Assert.That(await next.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Processor(ClientRoute route, CancellationToken ct)
    {
        const int Count = 50;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClientFor(route);
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(Count, ct);
        var processed = new ConcurrentDictionary<string, bool>();
        var errors = new ConcurrentQueue<Exception>();
        var done = new TaskCompletionSource();
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { MaxConcurrentCalls = 5 });
        processor.ProcessMessageAsync += args =>
        {
            processed[args.Message.MessageId] = true;
            if (processed.Count == Count)
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        };
        processor.ProcessErrorAsync += args =>
        {
            errors.Enqueue(args.Exception);
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        await Eventually.CompletesAsync(done.Task, ct);
        await processor.StopProcessingAsync(ct);

        await Assert.That(processed.Keys).IsEquivalentTo(sent.Select(message => message.MessageId));
        await Assert.That(errors).IsEmpty();
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    public async Task Message_of_200_KB(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClientFor(route);
        var body = new byte[200 * 1024];
        new Random(1).NextBytes(body);

        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage(body), ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(1, ct);
        await Assert.That(received[0].Body.ToMemory().Span.SequenceEqual(body)).IsTrue();
    }

    [Test]
    [MethodDataSource(nameof(Routes))]
    [Timeout(HangingTest.Limit)]
    public async Task Client_closes_while_a_receive_waits(ClientRoute route, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var other = broker.CreateClient();
        var client = broker.CreateClientFor(route, out var connections);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        // The first receive shows that the link is open.
        await other.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await receiver.CompleteMessageAsync((await receiver.ReceiveManyAsync(1, ct))[0], ct);
        // Longer than the test may take, so the test hangs when closing the client does not end the call.
        var waiting = receiver.ReceiveMessageAsync(HangingTest.ClientLimit, ct);

        await client.DisposeAsync();

        // How the client ends the call is its own affair.
        await Eventually.CompletesAsync(Task.WhenAny(waiting), ct);
        _ = waiting.Exception;

        // The client can finish before the server has read the close. Until then, the old receiver may still get a message.
        await connections.AssertEndedAsync(ct);

        // The closed client does not hold a later message.
        await other.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        var received = await other.CreateReceiver(scope["queue"]).ReceiveManyAsync(1, ct);
        await Assert.That(received[0].DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task One_connection_string_works_for_tcp_websockets_and_http(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var tcp = broker.CreateClientFor(ClientRoute.Tcp);
        await using var webSocket = broker.CreateClientFor(ClientRoute.WebSocket);
        var administration = new ServiceBusAdministrationClient(broker.ConnectionString);
        using var http = new HttpClient();
        var endpoint = ServiceBusConnectionStringProperties.Parse(broker.ConnectionString).Endpoint;
        var health = new UriBuilder(Uri.UriSchemeHttp, endpoint.Host, endpoint.Port, "health").Uri;

        // The two clients are open while the requests are answered.
        await tcp.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("tcp"), ct);
        await webSocket.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage("websocket"), ct);
        using var response = await GetAsync(http, health, ct);
        QueueProperties queue = await administration.GetQueueAsync(scope["queue"], ct);
        var first = await webSocket.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(1, ct);
        var second = await tcp.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(1, ct);

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(queue.Name).IsEqualTo(scope["queue"]);
        await Assert.That(first[0].Body.ToString()).IsEqualTo("tcp");
        await Assert.That(second[0].Body.ToString()).IsEqualTo("websocket");
    }

    [Test]
    public async Task Connections_of_all_kinds_at_once(CancellationToken ct)
    {
        const int Count = 100;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        var clients = Enumerable.Range(0, Count).Select(i => broker.CreateClientFor((ClientRoute)(i % 3))).ToArray();
        try
        {
            await Task.WhenAll(clients.Select((client, i) =>
                client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage($"{i}"), ct)));

            // Each client still has its connection, and gets one message.
            var received = await Task.WhenAll(clients.Select(client =>
                client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(1, ct)));

            await Assert.That(received.Select(messages => messages[0].Body.ToString()))
                .IsEquivalentTo(Enumerable.Range(0, Count).Select(i => $"{i}"));
        }
        finally
        {
            await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
        }
    }

    /// <summary>Sends a request to the AMQP port, which closes a connection whose first bytes are late. HttpClient does not connect again.</summary>
    private static async Task<HttpResponseMessage> GetAsync(HttpClient http, Uri uri, CancellationToken ct)
    {
        HttpRequestException? failure = null;
        var response = await FirstBytes.RetryLateAsync(
            async () =>
            {
                try
                {
                    return await http.GetAsync(uri, ct);
                }
                catch (HttpRequestException exception)
                {
                    failure = exception;
                    return null;
                }
            },
            response => response is null,
            ct);
        return response ?? throw new InvalidOperationException("The server did not answer the request.", failure);
    }
}
