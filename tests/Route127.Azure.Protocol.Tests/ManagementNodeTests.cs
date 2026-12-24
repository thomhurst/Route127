using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests how links find the management node of an entity. <see cref="ManagementOperationTests"/> tests what it answers.</summary>
public class ManagementNodeTests
{
    private const string Peek = "com.microsoft:peek-message";
    private const string Settle = "com.microsoft:update-disposition";
    private const string DeadLetterPath = "orders/$DeadLetterQueue";

    private readonly EntityLinkFixture _fixture = new();
    private readonly object _session = new();

    [Test]
    [Arguments("orders/$management")]
    [Arguments("/orders/$management")]
    [Arguments("ORDERS/$MANAGEMENT")]
    [Arguments("/orders/%24management")]
    [Arguments("amqps://localhost/orders/$management")]
    public async Task Every_form_of_an_address_finds_the_queue(string address)
    {
        // The other link always has the plain form, so both must lead to the same node.
        var receiver = _fixture.Client.OpenReceiver(_session, address: "orders/$management");
        var sender = _fixture.Client.OpenSender(_session, address: address);

        sender.Send(PeekRequest());

        await Assert.That(receiver.Responses.Single().Properties).IsEqualTo(NothingFound);
        await Assert.That(_fixture.Queue.Peeks.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments("orders/$DeadLetterQueue/$management", DeadLetterPath, EntityKind.DeadLetterQueue)]
    [Arguments("/orders/$deadletterqueue/$management", DeadLetterPath, EntityKind.DeadLetterQueue)]
    [Arguments("news/$management", "news", EntityKind.Topic)]
    [Arguments("news/Subscriptions/all/$management", "news/Subscriptions/all", EntityKind.Subscription)]
    [Arguments("a/b/c/$management", "a/b/c", EntityKind.Queue)]
    public async Task Every_kind_of_entity_has_a_node(string address, string path, EntityKind kind)
    {
        var entity = _fixture.Broker.TryGetEntity(path, out var existing)
            ? (FakeMessageEntity)existing
            : _fixture.Broker.Add(new FakeMessageEntity(path, kind));
        var receiver = _fixture.Client.OpenReceiver(_session, address: address);
        var sender = _fixture.Client.OpenSender(_session, address: address);

        sender.Send(PeekRequest());

        await Assert.That(receiver.Responses.Single().Properties).IsEqualTo(NothingFound);
        await Assert.That(entity.Peeks.Count).IsEqualTo(1);
        await Assert.That(_fixture.Queue.Peeks).IsEmpty();
    }

    [Test]
    [Arguments(LinkDirection.Incoming, "missing/$management", "missing")]
    [Arguments(LinkDirection.Outgoing, "missing/$management", "missing")]
    [Arguments(LinkDirection.Outgoing, "orders/missing/$management", "orders/missing")]
    [Arguments(LinkDirection.Outgoing, "$management", "$management")]
    public async Task A_missing_entity_is_refused(LinkDirection direction, string address, string path)
    {
        var refusal = _fixture.GetRefusal(direction, address);

        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-found");
        await Assert.That(refusal?.Description).StartsWith($"The messaging entity 'sb://localhost/{path}' could not be found.");
    }

    [Test]
    public async Task A_request_can_carry_the_largest_message_of_an_entity()
    {
        var sender = _fixture.Client.OpenSender(_session, address: "orders/$management");

        await Assert.That(sender.Result.MaxMessageSize).IsEqualTo(2_097_152ul);
        await Assert.That(sender.Link.GrantedCredit).IsEqualTo(100u);
    }

    // Our own choice: room for one message of the largest size, and for the rest of the request.
    [Test]
    [Arguments(1024 * 1024, 2 * 1024 * 1024)]
    [Arguments(100 * 1024 * 1024, 101 * 1024 * 1024)]
    public async Task Requests_can_be_larger_when_the_entity_accepts_larger_messages(int messageLimit, int expected)
    {
        var fixture = new EntityLinkFixture();
        fixture.Queue.SendLimit = messageLimit;

        var result = fixture.OpenSender("orders/$management").Result;

        await Assert.That((result.MaxMessageSize, result.MaxBlockSize)).IsEqualTo(((ulong)expected, 2 * 1024 * 1024));
    }

    [Test]
    public async Task Several_pairs_of_one_connection_do_not_mix_their_replies()
    {
        var first = _fixture.Client.OpenReceiver(_session, "a", "orders/$management", "reply-a");
        var second = _fixture.Client.OpenReceiver(_session, "b", "orders/$management", "reply-b");
        var deadLetter = _fixture.Client.OpenReceiver(_session, "c", "orders/$DeadLetterQueue/$management", "reply-a");
        var sender = _fixture.Client.OpenSender(_session, "a", "orders/$management");

        sender.Send(PeekRequest("reply-b"));
        sender.Send(PeekRequest("reply-a"));
        sender.Send(PeekRequest("reply-a"));

        await Assert.That(first.Responses.Length).IsEqualTo(2);
        await Assert.That(second.Responses.Length).IsEqualTo(1);
        await Assert.That(deadLetter.Responses).IsEmpty();
    }

    [Test]
    [Arguments("com.microsoft:renew-session-lock")]
    [Arguments("com.microsoft:get-session-state")]
    [Arguments("com.microsoft:set-session-state")]
    public async Task Session_of_a_link_that_is_not_open_is_lost(string operation)
    {
        _fixture.Broker.Add(new FakeMessageEntity("sessions", sessions: new FakeSessionManager()));
        var receiver = _fixture.Client.OpenReceiver(_session, address: "sessions/$management");
        var sender = _fixture.Client.OpenSender(_session, address: "sessions/$management");

        sender.Send(CreateRequest(
            [("operation", Text(operation)), ("associated-link-name", Text("link"))],
            Map(("session-id", Text("s")), ("session-state", "40"))));

        await AssertFailure(receiver.Responses.Single(), 410, "com.microsoft:session-lock-lost", "The session lock has expired.");
    }

    // OutgoingEntityLink gives the same error, because the result must not depend on the way to settle. A message with so many
    // properties also has a header that is too large, so clients can receive it only from the dead-letter subqueue.
    [Test]
    public async Task Too_many_changed_properties_are_refused_and_the_message_keeps_its_lock()
    {
        var clock = new FakeTimeProvider();
        var broker = new Broker.Broker(
            new BrokerClocks(clock, clock), new MessageRewriter(), new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("orders"));
        broker.TryGetEntity("orders", out var queue);
        broker.TryGetEntity(DeadLetterPath, out var deadLetterQueue);
        var full = ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties);
        queue!.Enqueue(Decode(full, Wire.Bytes(Data)).Message, default);
        var sink = new RecordingDeliverySink();
        deadLetterQueue!.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!.UpdateCredit(10, drain: false);
        var fixture = new ManagementFixture(broker, DeadLetterPath);
        var lockTokens = ("lock-tokens", Guids(sink.Deliveries.Single().LockToken));
        var changes = Map([.. Enumerable.Range(0, 1000).Select(i => ($"new-{i}", "41"))]);

        var refused = fixture.Send(
            Settle, lockTokens, ("disposition-status", Text("abandoned")), ("properties-to-modify", changes));
        var completed = fixture.Send(Settle, lockTokens, ("disposition-status", Text("completed")));

        await AssertFailure(refused, 400, "com.microsoft:argument-error", "The message would have too many application properties.");
        await Assert.That(completed.Properties).IsEqualTo(Ok);
    }

    private static byte[] PeekRequest(string? replyTo = null) => Join(
        Properties((0, "53 01"), (4, replyTo is null ? "40" : Text(replyTo))),
        ApplicationProperties(("operation", Text(Peek))),
        Wire.Bytes("00 53 77 " + Map(("from-sequence-number", "55 01"), ("message-count", "54 01"))));
}
