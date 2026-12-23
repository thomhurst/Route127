// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs
//   (MessagePropertiesShouldSupportValidPropertyTypes, CanSendMessageWithMaxSize, CanSendNullBodyMessage,
//   CanSendMultipleDataSections, CanSendValueSection, CanSendSequenceSection, CanRoundTripAmqpProperties)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs (NullableAmqpPropertiesRoundTripCorrectly)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs (CanSendReceivedMessage)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/sender_test.go (Test_Sender_SendMessages_resend)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Security.Cryptography;
using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>What a sender puts in a message reaches the receiver with its type.</summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class MessageTests(Route127Session broker)
{
    private static readonly DateTimeOffset Date = new(2021, 3, 24, 0, 0, 0, TimeSpan.Zero);
    private static readonly Guid Id = new("55f239a6-5d50-4f6d-8f84-deed326e4554");

    // Without some arrays of the original. Version 7.21.0 of the SDK cannot encode those of DateTimeOffset, TimeSpan and Uri, and
    // cannot decode those of decimal, also without a server.
    private static readonly object[] Values =
    [
        "string", new List<string> { "first", "second" }, 'c', 5, new[] { 5 }, long.MaxValue, new[] { long.MaxValue }, (byte)1, (sbyte)1,
        (short)1, (ushort)1, 3.1415926, new[] { 3.1415926 }, 3.1415926m, Date.UtcDateTime, new[] { Date.UtcDateTime },
        Date, TimeSpan.FromSeconds(5), new Uri("http://localHost"), Id, new[] { Id, Id },
        new Dictionary<string, string> { ["key"] = "value" },
        new Dictionary<string, char> { ["key"] = 'c' },
        new Dictionary<string, int> { ["key"] = 5 },
        new Dictionary<string, byte> { ["key"] = 1 },
        new Dictionary<string, sbyte> { ["key"] = 1 },
        new Dictionary<string, short> { ["key"] = 1 },
        new Dictionary<string, double> { ["key"] = 3.1415926 },
        new Dictionary<string, decimal> { ["key"] = 3.1415926m },
        new Dictionary<string, DateTime> { ["key"] = Date.UtcDateTime },
        new Dictionary<string, Guid> { ["key"] = Id },
        new Dictionary<string, object> { ["key1"] = "value", ["key2"] = 2 },
    ];

    private static readonly IList<object>[][] Sequences =
    [
        [["first", "second"], ["first", "second"]],
        [['c']],
        [[long.MaxValue], [long.MaxValue]],
        [[1], [1]],
        [[3.1415926, true], [3.1415926, true]],
        [[Date.UtcDateTime, true], [Date.UtcDateTime, true]],
        [["first", 1], ["second", 2]],
    ];

    // The original only checks the types. This also checks the values.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L19-L104
    [Test]
    public async Task MessagePropertiesShouldSupportValidPropertyTypes(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var properties = new Dictionary<string, object?>
        {
            ["byte"] = (byte)2, ["sbyte"] = (sbyte)3, ["char"] = 'c', ["short"] = (short)4, ["ushort"] = (ushort)5, ["int"] = 6, ["uint"] = 7u,
            ["long"] = 8L, ["ulong"] = 9ul, ["float"] = 10f, ["double"] = 11d, ["decimal"] = 12m, ["bool"] = true, ["Guid"] = Id,
            ["string"] = "value", ["Uri"] = new Uri("http://nonExistingServiceBusWebsite.com"), ["DateTime"] = Date.UtcDateTime,
            ["DateTimeOffset"] = Date.AddTicks(7), ["TimeSpan"] = TimeSpan.FromMinutes(5), ["null"] = null,
        };
        var message = new ServiceBusMessage();
        foreach (var (name, value) in properties)
        {
            message.ApplicationProperties.Add(name, value);
        }

        var received = await SendAndReceiveAsync(client, scope, message, ct);

        foreach (var (name, value) in properties)
        {
            await Assert.That(received.ApplicationProperties[name]?.GetType()).IsEqualTo(value?.GetType());
            await Assert.That(received.ApplicationProperties[name]).IsEqualTo(value);
        }
    }

    // Microsoft confirms this result for Azure, with the same names and values:
    // https://github.com/Azure/azure-service-bus-emulator-installer/issues/95
    [Test]
    public async Task Application_properties_whose_names_differ_only_in_case_are_merged(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var message = new ServiceBusMessage
        {
            ApplicationProperties = { ["Test"] = "v1", ["tEst"] = "v2", ["teSt"] = "v3", ["tesT"] = "v4" },
        };

        var received = await SendAndReceiveAsync(client, scope, message, ct);

        // The SDK can add properties of its own.
        var merged = received.ApplicationProperties.Where(property => property.Key.Equals("test", StringComparison.OrdinalIgnoreCase));
        await Assert.That(string.Join(';', merged.Select(property => $"{property.Key}={property.Value}"))).IsEqualTo("Test=v4");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L106-L123
    [Test]
    public async Task CanSendMessageWithMaxSize(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();

        // The original has 77. When something listens to its traces, as here, the SDK adds a property and needs 9 bytes more.
        // MessageSizeTests in Route127.Azure.Tests checks the exact limit.
        var body = RandomNumberGenerator.GetBytes((256 * 1024) - 86);

        var received = await SendAndReceiveAsync(client, scope, new ServiceBusMessage(body), ct);

        await Assert.That(received.Body.ToMemory().Span.SequenceEqual(body)).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L125-L141
    [Test]
    public async Task CanSendNullBodyMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();

        var received = await SendAndReceiveAsync(client, scope, new ServiceBusMessage((BinaryData?)null), ct);

        await Assert.That(received.Body.ToMemory().Length).IsEqualTo(0);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L371-L413
    [Test]
    public async Task CanSendMultipleDataSections(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        byte[][] sections = [RandomNumberGenerator.GetBytes(100), RandomNumberGenerator.GetBytes(100)];
        var body = AmqpMessageBody.FromData(sections.Select(section => new ReadOnlyMemory<byte>(section)));

        var received = await SendAndReceiveAsync(client, scope, CreateMessage(body), ct);

        received.GetRawAmqpMessage().Body.TryGetData(out var data);
        await Assert.That(data!.Select(section => Convert.ToHexString(section.Span))).IsEquivalentTo(sections.Select(Convert.ToHexString));
        await Assert.That(Convert.ToHexString(received.Body)).IsEqualTo(Convert.ToHexString([.. sections[0], .. sections[1]]));
    }

    // The original is one test for each value. This uses one queue for all.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L415-L486
    [Test]
    public Task CanSendValueSection(CancellationToken ct) => AssertBodiesAsync([.. Values.Select(AmqpMessageBody.FromValue)], ct);

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L488-L535
    [Test]
    public Task CanSendSequenceSection(CancellationToken ct) => AssertBodiesAsync([.. Sequences.Select(AmqpMessageBody.FromSequence)], ct);

    // The time-to-live replaces both times of the sender. The original compares them with its own clock, and this test with the
    // enqueued time.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Message/MessageLiveTests.cs#L562-L669
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanRoundTripAmqpProperties(bool enableSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(enableSession ? Topologies.SessionQueue : Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var message = CreateMessage(AmqpMessageBody.FromValue("body"));
        var sent = message.GetRawAmqpMessage();
        sent.Header.DeliveryCount = 3;
        sent.Header.Durable = true;
        sent.Header.FirstAcquirer = true;
        sent.Header.Priority = 1;
        sent.Header.TimeToLive = TimeSpan.FromSeconds(50);
        sent.Footer.Add("footerKey1", "footerVal1");
        sent.Footer.Add("footerKey2", null);
        sent.Properties.AbsoluteExpiryTime = Date.AddYears(100);
        sent.Properties.CreationTime = Date;
        sent.Properties.ContentEncoding = "compress";
        sent.Properties.ContentType = "application/json";
        sent.Properties.CorrelationId = new AmqpMessageId("correlationId");
        sent.Properties.GroupId = "groupId";
        sent.Properties.GroupSequence = 5;
        sent.Properties.MessageId = new AmqpMessageId("messageId");
        sent.Properties.ReplyTo = new AmqpAddress("replyTo");
        sent.Properties.ReplyToGroupId = "replyToGroupId";
        sent.Properties.Subject = "subject";
        sent.Properties.To = new AmqpAddress("to");
        sent.Properties.UserId = new byte[] { 1, 2, 3 };
        sent.ApplicationProperties.Add("applicationKey1", "applicationVal1");
        sent.DeliveryAnnotations.Add("deliveryAnnotationKey1", null);
        sent.DeliveryAnnotations.Add("deliveryAnnotationKey2", "deliveryAnnotationVal2");
        sent.MessageAnnotations.Add("messageAnnotationKey1", null);
        sent.MessageAnnotations.Add("messageAnnotationKey2", "messageAnnotationVal2");

        var delivered = await SendAndReceiveAsync(client, scope, message, ct, enableSession);
        var received = delivered.GetRawAmqpMessage();

        received.Body.TryGetValue(out var body);
        await Assert.That(body).IsEqualTo("body");
        // The broker counts the deliveries itself, and the SDK adds 1.
        await Assert.That(received.Header.DeliveryCount).IsEqualTo(1u);
        await Assert.That(received.Header.Durable).IsTrue();
        await Assert.That(received.Header.FirstAcquirer).IsTrue();
        await Assert.That(received.Header.Priority).IsEqualTo((byte)1);
        await Assert.That(received.Header.TimeToLive).IsEqualTo(TimeSpan.FromSeconds(50));
        await Assert.That(received.Properties.CreationTime).IsEqualTo(delivered.EnqueuedTime);
        await Assert.That(received.Properties.AbsoluteExpiryTime).IsEqualTo(delivered.EnqueuedTime.AddSeconds(50));
        await Assert.That(received.Properties.ContentEncoding).IsEqualTo("compress");
        await Assert.That(received.Properties.ContentType).IsEqualTo("application/json");
        await Assert.That(received.Properties.CorrelationId).IsEqualTo(new AmqpMessageId("correlationId"));
        await Assert.That(received.Properties.GroupId).IsEqualTo("groupId");
        await Assert.That(received.Properties.GroupSequence).IsEqualTo(5u);
        await Assert.That(received.Properties.MessageId).IsEqualTo(new AmqpMessageId("messageId"));
        await Assert.That(received.Properties.ReplyTo).IsEqualTo(new AmqpAddress("replyTo"));
        await Assert.That(received.Properties.ReplyToGroupId).IsEqualTo("replyToGroupId");
        await Assert.That(received.Properties.Subject).IsEqualTo("subject");
        await Assert.That(received.Properties.To).IsEqualTo(new AmqpAddress("to"));
        await Assert.That(Convert.ToHexString(received.Properties.UserId!.Value.Span)).IsEqualTo("010203");
        await Assert.That(received.ApplicationProperties["applicationKey1"]).IsEqualTo("applicationVal1");
        await Assert.That(received.DeliveryAnnotations["deliveryAnnotationKey1"]).IsNull();
        await Assert.That(received.DeliveryAnnotations["deliveryAnnotationKey2"]).IsEqualTo("deliveryAnnotationVal2");
        await Assert.That(received.MessageAnnotations["messageAnnotationKey1"]).IsNull();
        await Assert.That(received.MessageAnnotations["messageAnnotationKey2"]).IsEqualTo("messageAnnotationVal2");
        await Assert.That(received.Footer["footerKey1"]).IsEqualTo("footerVal1");
        await Assert.That(received.Footer["footerKey2"]).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs#L1868-L1928
    [Test]
    [Arguments(null)]
    [Arguments("")]
    public async Task NullableAmqpPropertiesRoundTripCorrectly(string? value, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();

        var received = await SendAndReceiveAsync(client, scope, new ServiceBusMessage { ReplyTo = value, To = value, CorrelationId = value }, ct);

        await Assert.That(received.ReplyTo).IsEqualTo(value);
        await Assert.That(received.To).IsEqualTo(value);
        await Assert.That(received.CorrelationId).IsEqualTo(value);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L398-L446
    [Test]
    public async Task CanSendReceivedMessage(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        var sent = await sender.SendManyAsync(10, ct);
        await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });

        foreach (var message in await receiver.ReceiveManyAsync(10, ct))
        {
            await sender.SendMessageAsync(new ServiceBusMessage(message), ct);
        }

        await MessagingExtensions.AssertSameAsync(await receiver.ReceiveManyAsync(10, ct), sent);
    }

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/sender_test.go#L172-L235
    [Test]
    [Arguments(ServiceBusReceiveMode.ReceiveAndDelete)]
    [Arguments(ServiceBusReceiveMode.PeekLock)]
    public async Task SendMessages_resend(ServiceBusReceiveMode mode, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = mode });
        var message = new ServiceBusMessage("ResendableMessage") { ApplicationProperties = { ["Status"] = "first send" } };

        foreach (var status in new[] { "first send", "resend" })
        {
            message.ApplicationProperties["Status"] = status;
            await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);
            var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That(received.ApplicationProperties["Status"]).IsEqualTo(status);
            await Assert.That(received.Body.ToString()).IsEqualTo("ResendableMessage");
            if (mode == ServiceBusReceiveMode.PeekLock)
            {
                await receiver.CompleteMessageAsync(received, ct);
            }

            message = new ServiceBusMessage(received);
        }
    }

    // The reason and the description: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-dead-letter-queues.
    // The quotas page says instead that the sender gets an exception.
    [Test]
    [Category("Unconfirmed")]
    public async Task Message_with_more_than_64_KB_of_properties_is_dead_lettered(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var text = new string('x', 30_000);
        var message = new ServiceBusMessage("body") { ApplicationProperties = { ["a"] = text, ["b"] = text, ["c"] = text } };

        await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);

        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.DeadLetterReason).IsEqualTo("HeaderSizeExceeded");
        await Assert.That(received.DeadLetterErrorDescription).IsEqualTo("The size quota for this stream exceeded the limit.");
        await Assert.That(received.ApplicationProperties["c"]).IsEqualTo(text);
    }

    private static ServiceBusMessage CreateMessage(AmqpMessageBody body)
    {
        var message = new ServiceBusMessage();
        message.GetRawAmqpMessage().Body = body;

        return message;
    }

    // The encoding includes the type of every value, also inside a list, a map or an array.
    private static string Encode(AmqpMessageBody body) => Convert.ToHexString(new AmqpAnnotatedMessage(body).ToBytes());

    private static async Task<ServiceBusReceivedMessage> SendAndReceiveAsync(
        ServiceBusClient client, EntityScope scope, ServiceBusMessage message, CancellationToken ct, bool enableSession = false)
    {
        await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);
        await using var receiver = enableSession
            ? await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct)
            : client.CreateReceiver(scope["queue"]);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await receiver.CompleteMessageAsync(received, ct);

        return received;
    }

    private async Task AssertBodiesAsync(IReadOnlyList<AmqpMessageBody> bodies, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
        foreach (var body in bodies)
        {
            await client.CreateSender(scope["queue"]).SendMessageAsync(CreateMessage(body), ct);
        }

        var received = await receiver.ReceiveManyAsync(bodies.Count, ct);
        for (var i = 0; i < bodies.Count; i++)
        {
            await Assert.That(Encode(received[i].GetRawAmqpMessage().Body)).IsEqualTo(Encode(bodies[i])).Because($"body {i} must not change");
            await Assert.That(Encode(new ServiceBusMessage(received[i]).GetRawAmqpMessage().Body)).IsEqualTo(Encode(bodies[i]));
            await Assert.That(() => received[i].Body).Throws<NotSupportedException>();
        }
    }
}
