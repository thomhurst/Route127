using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using TUnit.Assertions.Enums;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operation that stores messages for later. <see cref="SequenceNumberOperationTests"/> has the one that cancels.</summary>
public class ScheduleMessageOperationTests
{
    private const string Schedule = "com.microsoft:schedule-message";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string OutOfRange = "com.microsoft:argument-out-of-range";

    // 1970-01-01T00:00:01Z
    private const string OneSecond = "83 00 00 00 00 00 00 03 e8";

    private static readonly byte[] Scheduled = Join(
        Annotations(("x-opt-scheduled-enqueue-time", OneSecond)), Properties((0, Text("id"))), Wire.Bytes(Data));

    private readonly ManagementFixture _fixture = new();

    public ScheduleMessageOperationTests() =>
        _fixture.Entity.SendLimit = 1024;

    // .NET and Go fail on a list, and .NET also on an empty array.
    [Test]
    public async Task Numbers_are_returned_as_an_array_of_long_in_the_order_of_the_request()
    {
        var response = Send(Entry(Scheduled), Entry(Wire.Bytes(Data)));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(response.Body).IsEqualTo(
            "00 53 77 " + Map(("sequence-numbers", Wire.Write((ref AmqpWriter writer) => writer.WriteInt64Array([1, 2])))));
        var enqueued = _fixture.Entity.Enqueued;
        await Assert.That(enqueued.Select(call => call.Options.ScheduledEnqueueTime))
            .IsEquivalentTo([DateTimeOffset.UnixEpoch.AddSeconds(1), (DateTimeOffset?)null], CollectionOrdering.Matching);
        await Assert.That(Wire.Hex(enqueued[0].Message.Bytes.Span)).IsEqualTo(Wire.Hex(Scheduled));
        await Assert.That(enqueued.All(call => call.Transaction is null)).IsTrue();
    }

    [Test]
    public async Task Metrics_count_the_messages_that_a_disabled_entity_refuses()
    {
        _fixture.Entity.Error = new BrokerError(BrokerErrorCode.EntityDisabled);
        using var recorder = new MeterRecorder(_fixture.Meter);

        Send(Entry(Scheduled), Entry(Scheduled));

        await Assert.That(recorder.Counters).IsEqualTo("route127.messages.rejected{entity=orders,reason=other}=2");
    }

    [Test]
    public async Task Keys_of_an_entry_count_only_for_values_that_the_message_lacks()
    {
        (string, string)[] keys =
            [("message-id", Text("other")), ("session-id", Text("s")), ("partition-key", Text("s")), ("via-partition-key", Text("via"))];
        var complete = Join(
            Annotations(("x-opt-partition-key", Text("own"))), Properties((0, Text("id")), (10, Text("own"))), Wire.Bytes(Data));

        var response = Send(Entry(complete, keys), Entry(Wire.Bytes(Data), keys));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.Entity.Enqueued.Select(call => call.Options)).IsEquivalentTo(
            [
                new SendOptions { MessageId = "id", SessionId = "own", PartitionKey = "own" },
                new SendOptions { MessageId = "other", SessionId = "s", PartitionKey = "s" },
            ],
            CollectionOrdering.Matching);
    }

    [Test]
    public async Task Receivers_see_the_values_that_an_entry_adds_to_its_message()
    {
        var broker = new Broker.Broker(
            new BrokerClocks(new FakeTimeProvider(DateTimeOffset.UnixEpoch), new FakeTimeProvider()), new MessageRewriter(),
            new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("orders") { RequiresSession = true });
        broker.TryGetEntity("orders", out var queue);
        var fixture = new ManagementFixture(broker, "orders");
        var message = Join(
            Annotations(("x-opt-scheduled-enqueue-time", OneSecond)), Properties((3, Text("subject"))), Wire.Bytes(Data));

        var response = fixture.Send(
            Schedule, ("messages", List(Entry(message, ("message-id", "53 07"), ("session-id", Text("s")), ("partition-key", Text("s"))))));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var peeked = new OutgoingDelivery[1];
        await Assert.That(queue!.Peek(0, "s", peeked).Value).IsEqualTo(1);
        var decoded = MessageDecoder.TryDecode(peeked[0].Message.Bytes.Span, addMissingId: false, out var item, out _);
        await Assert.That(decoded).IsTrue();
        await Assert.That(item.Options).IsEqualTo(new SendOptions
        {
            MessageId = "7", SessionId = "s", PartitionKey = "s", ScheduledEnqueueTime = DateTimeOffset.UnixEpoch.AddSeconds(1),
        });
        await Assert.That(Wire.Hex(item.Message.GetSection(item.Message.Sections.Properties))).Contains(Text("subject"));
    }

    // As in a normal send. The text of a binary id has two characters for each byte, so as a string it could be too long.
    [Test]
    [Arguments("a1 02 69 64")]
    [Arguments("53 07")]
    [Arguments("80 ff ff ff ff ff ff ff ff")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff")]
    [Arguments(null, DisplayName = "The longest binary id")]
    public async Task Added_message_id_keeps_its_type(string? encoded)
    {
        encoded ??= Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(new byte[128]));

        var response = Send(Entry(Wire.Bytes(Data), ("message-id", encoded)));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var stored = _fixture.Entity.Enqueued.Single();
        await Assert.That(Wire.Hex(stored.Message.GetSection(stored.Message.Sections.Properties))).EndsWith(" 01 " + encoded);
        await Assert.That(MessageDecoder.TryDecode(stored.Message.Bytes.Span, addMissingId: false, out var item, out _)).IsTrue();
        await Assert.That(item.Options.MessageId).IsEqualTo(stored.Options.MessageId);
    }

    [Test]
    public async Task Added_binary_message_id_has_the_limit_of_a_normal_send()
    {
        var tooLong = Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(new byte[129]));

        await AssertFailure(
            Send(Entry(Wire.Bytes(Data), ("message-id", tooLong))), 400, OutOfRange, "The message id is longer than 128 characters.");
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();
    }

    [Test]
    public async Task Added_values_count_towards_the_size_of_the_message()
    {
        var largest = CreateBody(1024 - 8);

        var response = Send(Entry(largest, ("session-id", Text("s"))));

        await AssertFailure(response, 403, "amqp:link:message-size-exceeded", "but can have at most 1024.");
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();
    }

    [Test]
    public async Task Request_can_have_as_many_messages_as_a_cancel_can_have_numbers()
    {
        var entry = Entry(Wire.Bytes(Data));
        string[] entries = [.. Enumerable.Repeat(entry, 10_000)];

        var refused = Send([.. entries, entry]);
        await AssertFailure(refused, 400, OutOfRange, "'messages' has 10001 entries, but can have at most 10000.");
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();

        await Assert.That(Send(entries).Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.Entity.Enqueued.Count).IsEqualTo(10_000);
    }

    [Test]
    [Arguments(null)]
    [Arguments("40")]
    public async Task Message_gets_a_new_id_when_its_entry_has_none_either(string? encoded)
    {
        (string, string)[] keys = encoded is null ? [("session-id", Text("s"))] : [("message-id", encoded), ("session-id", Text("s"))];

        var response = Send(Entry(Wire.Bytes(Data), keys), Entry(Wire.Bytes(Data), keys));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var ids = _fixture.Entity.Enqueued.Select(call => ReadId(call.Message)).ToArray();
        await Assert.That(ids.Distinct().Count()).IsEqualTo(2);
        await Assert.That(ids).DoesNotContain((string?)null);
        await Assert.That(_fixture.Entity.Enqueued.Select(call => call.Options)).IsEquivalentTo(
            [new SendOptions { SessionId = "s" }, new SendOptions { SessionId = "s" }]);
    }

    // .NET sends null for a message without an id, and Go sends the type that the application chose.
    [Test]
    [Arguments(null, null)]
    [Arguments("40", null)]
    [Arguments("53 07", "7")]
    [Arguments("a0 02 0a ff", "0AFF")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", "00112233-4455-6677-8899-aabbccddeeff")]
    public async Task Message_id_can_be_missing_or_have_any_type_of_an_id(string? encoded, string? expected)
    {
        var response = Send(encoded is null ? Entry(Wire.Bytes(Data)) : Entry(Wire.Bytes(Data), ("message-id", encoded)));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.Entity.Enqueued.Single().Options.MessageId).IsEqualTo(expected);
    }

    public static IEnumerable<(string? Messages, string Condition, string Error)> InvalidLists()
    {
        var valid = Entry(Scheduled);
        var longText = Text(new string('x', 129));
        yield return (null, ArgumentError, "The key 'messages' is missing.");
        yield return ("40", ArgumentError, "The key 'messages' is missing.");
        yield return (valid, ArgumentError, "'messages' is not a list");
        yield return ("45", ArgumentError, "'messages' is empty");
        yield return (List(valid, "54 01"), ArgumentError, "Entry 1 of 'messages' is invalid. It is not a map.");
        yield return (List(valid, Map(("message-id", Text("id")))), ArgumentError, "Entry 1 of 'messages' is invalid. The key 'message' is missing.");
        yield return (List(Map(("message", "40"))), ArgumentError, "The key 'message' is missing.");
        yield return (List(Map(("message", Text("text")))), ArgumentError, "'message' is not binary");
        yield return (List(valid, Entry(Wire.Bytes("00 53 75 a0 ff 01"))), ArgumentError, "Entry 1 of 'messages' is invalid. The message is not valid AMQP.");
        yield return (List(valid, Entry(Join(Properties((0, longText)), Wire.Bytes(Data)))), OutOfRange, "The message id is longer than 128 characters.");
        yield return (List(valid, Entry(Wire.Bytes(Data), ("message-id", longText))), OutOfRange, "The message id is longer than 128 characters.");
        yield return (List(valid, Entry(Wire.Bytes(Data), ("session-id", longText))), OutOfRange, "The session id is longer than 128 characters.");
        yield return (List(valid, Entry(Wire.Bytes(Data), ("partition-key", longText))), OutOfRange, "The partition key is longer than 128 characters.");
        yield return (List(Entry(Wire.Bytes(Data), ("message-id", "41"))), ArgumentError, "'message-id' has the wrong type");
        yield return (List(Entry(Wire.Bytes(Data), ("session-id", "41"))), ArgumentError, "'session-id' is not a string");
        yield return (List(Entry(Wire.Bytes(Data), ("partition-key", "41"))), ArgumentError, "'partition-key' is not a string");
    }

    [Test]
    [MethodDataSource(nameof(InvalidLists))]
    public async Task Invalid_request_stores_nothing(string? messages, string condition, string error)
    {
        var response = _fixture.Send(Schedule, messages is null ? [] : [("messages", messages)]);

        await AssertFailure(response, 400, condition, error);
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();
    }

    [Test]
    public async Task Each_message_can_be_as_large_as_in_a_normal_send()
    {
        // The section has 8 bytes besides the zeros.
        var largest = CreateBody(1024 - 8);
        await Assert.That(largest.Length).IsEqualTo(1024);

        var accepted = Send(Entry(largest), Entry(largest));
        var refused = Send(Entry(largest), Entry(CreateBody(1024 - 7)));

        await Assert.That(accepted.Properties).IsEqualTo(Ok);
        await AssertFailure(
            refused, 403, "amqp:link:message-size-exceeded", "Entry 1 of 'messages' is invalid. The message has 1025 bytes, but can have at most 1024.");
        await Assert.That(_fixture.Entity.Enqueued.Count).IsEqualTo(2);
    }

    [Test]
    [Arguments("orders/$DeadLetterQueue", "Messages cannot be sent to a subqueue.")]
    [Arguments("events/Subscriptions/all", "Messages cannot be sent to a subscription.")]
    public async Task Entity_that_clients_cannot_send_to_is_refused(string path, string expected)
    {
        var broker = new Broker.Broker(
            new BrokerClocks(new FakeTimeProvider(), new FakeTimeProvider()), new MessageRewriter(),
            new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("orders"));
        broker.Namespace.CreateTopic(new TopicDescription("events"));
        broker.Namespace.CreateSubscription(new SubscriptionDescription("events", "all"), null);
        await Assert.That(broker.TryGetEntity(path, out var entity)).IsTrue();

        var response = new ManagementFixture(broker, path).Send(Schedule, ("messages", List(Entry(Scheduled))));

        await AssertFailure(response, 400, "amqp:not-allowed", expected);
        await Assert.That(entity!.Peek(0, null, new OutgoingDelivery[1]).Value).IsEqualTo(0);
    }

    [Test]
    public async Task Error_of_the_broker_is_returned()
    {
        _fixture.Entity.Error = new BrokerError(BrokerErrorCode.EntityDisabled);

        await AssertFailure(Send(Entry(Scheduled)), 400, "com.microsoft:entity-disabled", "disabled");
    }

    [Test]
    public async Task Message_can_be_scheduled_peeked_and_cancelled_on_the_real_broker()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var broker = new Broker.Broker(
            new BrokerClocks(clock, new FakeTimeProvider()), new MessageRewriter(),
            new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("orders"));
        broker.TryGetEntity("orders", out var queue);
        var fixture = new ManagementFixture(broker, "orders");
        string Numbers(params long[] values) => Wire.Write((ref AmqpWriter writer) => writer.WriteInt64Array(values));

        var scheduled = fixture.Send(Schedule, ("messages", List(Entry(Scheduled), Entry(Scheduled))));
        await Assert.That(scheduled.Body).IsEqualTo("00 53 77 " + Map(("sequence-numbers", Numbers(1, 2))));
        var peeked = new OutgoingDelivery[3];
        await Assert.That(queue!.Peek(0, null, peeked).Value).IsEqualTo(2);
        await Assert.That(peeked[0].State).IsEqualTo(MessageState.Scheduled);

        await Assert.That(fixture.Send("com.microsoft:cancel-scheduled-message", ("sequence-numbers", Numbers(1))).Properties).IsEqualTo(Ok);
        clock.Advance(TimeSpan.FromSeconds(1));

        // The number changes when the message becomes active, so the old one is unknown.
        await AssertFailure(
            fixture.Send("com.microsoft:cancel-scheduled-message", ("sequence-numbers", Numbers(2))), 404,
            "com.microsoft:message-not-found", "The requested message was not found.");
        await Assert.That(queue.Peek(0, null, peeked).Value).IsEqualTo(1);
        await Assert.That((peeked[0].SequenceNumber, peeked[0].State, peeked[0].EnqueuedTime))
            .IsEqualTo((3L, MessageState.Active, DateTimeOffset.UnixEpoch.AddSeconds(1)));
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        byte[][] requests =
        [
            CreateRequest(
                [("operation", Text(Schedule))],
                Map(("messages", List(
                    Entry(Scheduled, ("message-id", Text("id")), ("session-id", Text("s")), ("partition-key", Text("s"))),
                    Entry(Wire.Bytes(Data), ("message-id", "53 07")))))),
        ];

        await AssertNeverThrows(_fixture, requests, seed: 28);
    }

    private TestResponse Send(params string[] entries) => _fixture.Send(Schedule, ("messages", List(entries)));

    private static string Entry(byte[] message, params (string Key, string Value)[] keys) =>
        Map([("message", Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(message))), .. keys]);

    private static string List(params string[] elements) => Wire.Write((ref AmqpWriter writer) =>
    {
        var list = writer.BeginList();
        foreach (var element in elements)
        {
            writer.WriteEncoded(Wire.Bytes(element));
        }

        writer.EndList(list, elements.Length);
    });
}
