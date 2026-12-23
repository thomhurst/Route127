using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Links on the real broker, for behaviour that neither side shows alone.</summary>
public class BrokerBoundaryTests
{
    private const uint BatchFormat = 0x80013700;

    private readonly Broker.Broker _broker;
    private readonly TestClient _client;

    public BrokerBoundaryTests()
    {
        var clock = new FakeTimeProvider();
        _broker = new Broker.Broker(
            new BrokerClocks(clock, clock), new MessageRewriter(), new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        _broker.Namespace.CreateQueue(new QueueDescription("orders"));
        _broker.Namespace.CreateQueue(new QueueDescription("sessions") { RequiresSession = true });
        _client = TestClient.For(new ServiceBusLinkResolver(_broker, new MemoryBudget(long.MaxValue), clock, new RecordingLogger()));
    }

    [Test]
    public async Task A_batch_arrives_as_separate_messages_in_order()
    {
        var sender = OpenSender();

        // The envelope has values of its own, which no message gets.
        sender.Send(
            TestMessage.Join(
                TestMessage.Annotations(("x-opt-partition-key", TestMessage.Text("envelope"))),
                TestMessage.Properties((0, TestMessage.Text("envelope")), (10, TestMessage.Text("envelope"))),
                TestMessage.BatchEntry(CreateMessage(1)), TestMessage.BatchEntry(CreateMessage(2)), TestMessage.BatchEntry(CreateMessage(3))),
            format: BatchFormat);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        var receiver = OpenReceiver();
        await Assert.That(TestMessage.Join(receiver.Link.Transfers.Select(Describe))).IsEqualTo("id1 n=1;id2 n=2;id3 n=3");
        await Assert.That(receiver.Link.Transfers.All(transfer => transfer.MessageFormat == 0)).IsTrue();
    }

    [Test]
    public async Task A_batch_with_one_bad_message_stores_nothing_and_gets_one_answer()
    {
        var sender = OpenSender();
        var good = TestMessage.BatchEntry(CreateMessage(1));

        sender.Send(TestMessage.Join(good, TestMessage.BatchEntry(Wire.Bytes("00 53 75 a0 ff 01")), good), format: BatchFormat);
        sender.Send(TestMessage.Annotations(("a", "40")), format: BatchFormat);
        sender.Send(CreateMessage(2));

        await Assert.That(sender.Outcomes).IsEquivalentTo(
            ["Rejected com.microsoft:argument-error", "Rejected com.microsoft:argument-error", "Accepted"]);
        await Assert.That(PeekNumbers("orders")).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task A_batch_with_one_message_without_a_session_stores_nothing()
    {
        var sender = _client.OpenSender(new object(), address: "sessions");
        var withSession = TestMessage.BatchEntry(
            TestMessage.Join(TestMessage.Properties((10, TestMessage.Text("a"))), Wire.Bytes(TestMessage.Data)));

        // The session id of the envelope does not help the second message.
        sender.Send(
            TestMessage.Join(TestMessage.Properties((10, TestMessage.Text("a"))), withSession, TestMessage.BatchEntry(CreateMessage(1))),
            format: BatchFormat);
        sender.Send(TestMessage.Join(withSession, withSession), format: BatchFormat);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-allowed", "Accepted"]);
        await Assert.That(PeekNumbers("sessions")).IsEquivalentTo([1L, 2L]);
    }

    // So many properties are also more bytes than a header can have.
    [Test]
    public async Task A_message_with_the_most_properties_is_dead_lettered_and_can_be_read()
    {
        var sender = OpenSender();

        sender.Send(TestMessage.Join(
            TestMessage.ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties), Wire.Bytes(TestMessage.Data)));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted"]);
        await Assert.That(PeekNumbers("orders")).IsEmpty();
        var receiver = OpenReceiver("orders/$DeadLetterQueue");
        await Assert.That(GetPairs(receiver.Link.Transfers.Single()))
            .EndsWith($";DeadLetterReason={Hex("HeaderSizeExceeded")};DeadLetterErrorDescription={Hex("The size quota for this stream exceeded the limit.")}");

        static string Hex(string text) => Wire.Hex(Wire.Bytes(TestMessage.Text(text)));
    }

    [Test]
    [Arguments(OutcomeKind.Modified)]
    [Arguments(OutcomeKind.Rejected)]
    public async Task Too_many_properties_to_modify_are_refused_and_the_message_keeps_its_lock(OutcomeKind kind)
    {
        OpenSender().Send(CreateMessage(1));
        var receiver = OpenReceiver();
        var tag = receiver.Link.Transfers.Single().DeliveryTag;
        var changes = TestMessage.ManyPairs(AmqpDescriptor.MessageAnnotations, MessageLimits.MaxPairs)[3..];

        receiver.Endpoint.OnDisposition(1, tag, new DeliveryOutcome { Kind = kind, EncodedInfo = changes });
        receiver.Endpoint.OnDisposition(2, tag, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        await Assert.That(receiver.Link.Settlements.Select(item => $"{item.Outcome.Kind} {item.Outcome.Error?.Condition}".TrimEnd()))
            .IsEquivalentTo(["Rejected com.microsoft:argument-error", "Accepted"]);
        await Assert.That(PeekNumbers("orders")).IsEmpty();
        await Assert.That(PeekNumbers("orders/$DeadLetterQueue")).IsEmpty();
    }

    // A message with so many properties has a large header, so the broker has moved it to the dead-letter subqueue.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Changes_that_give_a_message_too_many_properties_are_refused_and_it_keeps_its_lock(bool isManagement)
    {
        const string Path = "orders/$DeadLetterQueue";
        OpenSender().Send(TestMessage.Join(
            TestMessage.ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties), Wire.Bytes(TestMessage.Data)));
        OpenReceiver();
        var receiver = OpenReceiver(Path);
        var tag = receiver.Link.Transfers.Single().DeliveryTag;
        (string, string)[] changes =
            [.. Enumerable.Range(0, MessageLimits.MaxPairs - MessageLimits.MaxApplicationProperties).Select(i => ($"new{i}", "40"))];

        if (isManagement)
        {
            var management = new ManagementFixture(_broker, Path);
            var response = management.Send(
                "com.microsoft:update-disposition",
                ("lock-tokens", ManagementFixture.Guids(new Guid(tag))),
                ("disposition-status", TestMessage.Text("abandoned")),
                ("properties-to-modify", ManagementFixture.Map(changes)));

            await ManagementFixture.AssertFailure(response, 400, "com.microsoft:argument-error", "too many application properties");
            await Assert.That(management.Logger.GetTexts(LogLevel.Error)).IsEmpty();
        }
        else
        {
            receiver.Endpoint.OnDisposition(
                1, tag, new DeliveryOutcome { Kind = OutcomeKind.Modified, EncodedInfo = EntityLinkFixture.Map(changes) });

            var error = receiver.Link.Settlements.Single().Outcome.Error;
            await Assert.That(error?.Condition).IsEqualTo("com.microsoft:argument-error");
            await Assert.That(error?.Description).Contains("too many application properties");
        }

        receiver.Endpoint.OnDisposition(2, tag, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await Assert.That(receiver.Link.Settlements[^1].Outcome.Kind).IsEqualTo(OutcomeKind.Accepted);
        await Assert.That(PeekNumbers(Path)).IsEmpty();
    }

    [Test]
    public async Task A_sender_whose_queue_was_deleted_has_to_attach_again_to_use_a_new_queue()
    {
        var sender = OpenSender();
        _broker.Namespace.DeleteQueue("orders");
        sender.Send(CreateMessage(1));
        _broker.Namespace.CreateQueue(new QueueDescription("orders"));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-found"]);
        await Assert.That(sender.Link.DetachError?.Condition).IsEqualTo("amqp:not-found");
        var next = OpenSender();
        next.Send(CreateMessage(2));
        await Assert.That(next.Outcomes).IsEquivalentTo(["Accepted"]);
    }

    // .NET sends the whole path of a subqueue as the audience of its token:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L386
    [Test]
    [Arguments("orders")]
    [Arguments("orders/$DeadLetterQueue")]
    [Arguments("orders/$DeadLetterQueue/$management")]
    [Arguments("events")]
    [Arguments("events/Subscriptions/all")]
    [Arguments("events/Subscriptions/all/$DeadLetterQueue")]
    public async Task A_token_for_an_entity_or_its_dead_letter_queue_is_accepted(string path)
    {
        CreateSubscription();

        await Assert.That(SendToken(path)).StartsWith("status-code=71 00 00 00 ca;");
    }

    // The transfer subqueue does not exist until https://github.com/thomhurst/Route127/issues/33, for a token and for a link.
    [Test]
    [Arguments("orders/$DeadLetterQueue")]
    [Arguments("orders/$Transfer/$DeadLetterQueue")]
    [Arguments("events/Subscriptions/all/$Transfer/$DeadLetterQueue")]
    [Arguments("missing/$DeadLetterQueue")]
    public async Task A_token_is_refused_exactly_when_a_link_does_not_find_the_entity(string path)
    {
        CreateSubscription();

        var isRefused = SendToken(path).StartsWith("status-code=71 00 00 01 94;", StringComparison.Ordinal);

        var link = _client.Attach(new object(), new FakeAmqpLink(), "receiver", LinkDirection.Outgoing, path);
        await Assert.That(isRefused).IsEqualTo(link.Refusal?.Condition == "amqp:not-found");
    }

    private void CreateSubscription()
    {
        _broker.Namespace.CreateTopic(new TopicDescription("events"));
        _broker.Namespace.CreateSubscription(new SubscriptionDescription("events", "all"), defaultRule: null);
    }

    /// <summary>Sends a token for a path and returns the application properties of the response.</summary>
    private string SendToken(string path)
    {
        var session = new object();
        var sender = _client.OpenSender(session);
        var receiver = _client.OpenReceiver(session);
        sender.Send(CbsNodeTests.Request(audience: "sb://localhost/" + path));

        return receiver.Responses.Single().Properties;
    }

    private static byte[] CreateMessage(int number)
    {
        var text = number.ToString(CultureInfo.InvariantCulture);
        return TestMessage.Join(
            TestMessage.Properties((0, TestMessage.Text("id" + text))),
            TestMessage.ApplicationProperties(("n", TestMessage.Text(text))),
            Wire.Bytes(TestMessage.Data));
    }

    private static byte[] GetBytes(Testing.RecordedTransfer transfer) => [.. transfer.Prefix, .. transfer.Payload.Span];

    private static string GetPairs(Testing.RecordedTransfer transfer)
    {
        var message = GetBytes(transfer);
        return TestMessage.Pairs(SectionScanner.Scan(message).ApplicationProperties.Slice(message));
    }

    private static string Describe(Testing.RecordedTransfer transfer)
    {
        var item = TestMessage.Decode(GetBytes(transfer));
        new MessagePropertyReaderFactory().Create(item.Message).TryGetUser("n", out var number);
        return $"{item.Options.MessageId}{item.Options.SessionId}{item.Options.PartitionKey} n={number.Reference}";
    }

    private TestSender OpenSender() => _client.OpenSender(new object(), address: "orders");

    private TestReceiver OpenReceiver(string address = "orders") => _client.OpenReceiver(new object(), address: address);

    private long[] PeekNumbers(string path)
    {
        var destination = new OutgoingDelivery[10];
        _broker.TryGetEntity(path, out var entity);
        return [.. destination[..entity!.Peek(0, sessionId: null, destination).Value].Select(delivery => delivery.SequenceNumber)];
    }
}
