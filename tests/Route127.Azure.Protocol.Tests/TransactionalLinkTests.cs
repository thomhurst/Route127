using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Links whose messages and outcomes belong to a transaction, on a broker that records the calls.</summary>
public class TransactionalLinkTests
{
    private const uint BatchFormat = 0x80013700;

    private static readonly byte[] Message = Wire.Bytes(TestMessage.Data);
    private static readonly byte[] Batch = TestMessage.Join(TestMessage.BatchEntry(Message), TestMessage.BatchEntry(Message));
    private static readonly Guid LockToken = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");

    private readonly EntityLinkFixture _fixture = new();
    private readonly object _session = new();
    private readonly FakeMessageEntity _other;

    public TransactionalLinkTests() => _other = _fixture.Broker.Add(new FakeMessageEntity("other"));

    [Test]
    [Arguments(0u, 1)]
    [Arguments(BatchFormat, 2)]
    public async Task Message_is_stored_in_its_transaction_and_the_answer_has_the_id(uint format, int count)
    {
        var transaction = _fixture.Begin();
        var sender = _fixture.OpenSender();

        sender.Send(format == 0 ? Message : Batch, transactionId: Hex(transaction), format: format);
        sender.Send(Message);

        await Assert.That(_fixture.Queue.Enqueued.Count(call => ReferenceEquals(call.Transaction, transaction))).IsEqualTo(count);
        await Assert.That(_fixture.Queue.Enqueued[^1].Transaction).IsNull();
        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted"]);
        await Assert.That(sender.Link.Settlements.Select(item => Wire.Hex(item.Outcome.TransactionId))).IsEquivalentTo([Hex(transaction), ""]);
    }

    [Test]
    [Arguments(0u, 1)]
    [Arguments(BatchFormat, 2)]
    public async Task Message_to_another_entity_goes_via_the_first_one_of_the_group(uint format, int count)
    {
        _fixture.OpenCoordinator(_session);
        _fixture.OpenReceiver(session: _session);
        var transaction = _fixture.Begin();
        var sender = _fixture.OpenSender("other", _session);

        sender.Send(format == 0 ? Message : Batch, transactionId: Hex(transaction), format: format);
        sender.Send(Message);

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Accepted", "Accepted"]);
        await Assert.That(_fixture.Queue.EnqueuedTransfers.Select(call => (call.DestinationPath, call.Transaction))).IsEquivalentTo(
            Enumerable.Repeat(("other", transaction), count));
        await Assert.That(_other.Enqueued.Single().Transaction).IsNull();
    }

    [Test]
    public async Task Message_to_the_first_entity_of_the_group_is_stored_directly()
    {
        _fixture.OpenCoordinator(_session);
        var sender = _fixture.OpenSender(session: _session);
        var transaction = _fixture.Begin();

        sender.Send(Message, transactionId: Hex(transaction));

        await Assert.That(_fixture.Queue.Enqueued.Single().Transaction).IsSameReferenceAs(transaction);
        await Assert.That(_fixture.Queue.EnqueuedTransfers).IsEmpty();
    }

    [Test]
    public async Task Without_a_group_a_message_is_never_transferred()
    {
        _fixture.OpenReceiver(session: _session);
        _fixture.OpenCoordinator(_session);
        var sender = _fixture.OpenSender("other", _session);
        var transaction = _fixture.Begin();

        sender.Send(Message, transactionId: Hex(transaction));

        await Assert.That(_other.Enqueued.Single().Transaction).IsSameReferenceAs(transaction);
        await Assert.That(_fixture.Queue.EnqueuedTransfers).IsEmpty();
    }

    [Test]
    public async Task Message_is_refused_when_the_entity_on_the_way_is_gone()
    {
        _fixture.OpenCoordinator(_session);
        _fixture.OpenReceiver(session: _session);
        var sender = _fixture.OpenSender("other", _session);
        _fixture.Broker.Remove("orders");

        sender.Send(Message, transactionId: Hex(_fixture.Begin()));

        await Assert.That(sender.Outcomes).IsEquivalentTo(["Rejected amqp:not-allowed"]);
        await Assert.That(sender.Link.IsDetached).IsFalse();
        await Assert.That(_other.Enqueued).IsEmpty();
    }

    // A plain "rejected", which both SDKs read. Outside of a transaction the link ends with its entity.
    [Test]
    [Arguments(BrokerErrorCode.TransactionUnknown, "amqp:transaction:unknown-id")]
    [Arguments(BrokerErrorCode.TransactionRolledBack, "amqp:transaction:rollback")]
    [Arguments(BrokerErrorCode.TransactionTimeout, "amqp:transaction:timeout")]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed")]
    [Arguments(BrokerErrorCode.EntityNotFound, "amqp:not-found")]
    [Arguments(BrokerErrorCode.EntityDisabled, "com.microsoft:entity-disabled")]
    public async Task Refused_message_does_not_end_the_link(BrokerErrorCode code, string condition)
    {
        var sender = _fixture.OpenSender();
        _fixture.Queue.Error = new BrokerError(code);

        sender.Send(Message, transactionId: Hex(_fixture.Begin()));

        await Assert.That(sender.Outcomes).IsEquivalentTo([$"Rejected {condition}"]);
        await Assert.That(sender.Link.Settlements.Single().Outcome.TransactionId).IsEmpty();
        await Assert.That(sender.Link.IsDetached).IsFalse();
    }

    // The client has no other way to learn that its transaction lacks the message.
    [Test]
    public async Task Refused_message_that_was_sent_settled_ends_the_link()
    {
        var sender = _fixture.OpenSender();

        sender.Send(Message, settled: true, transactionId: "01");

        await Assert.That(sender.Outcomes).IsEmpty();
        await Assert.That(sender.Link.DetachError?.Condition).IsEqualTo("amqp:transaction:unknown-id");
    }

    [Test]
    [Arguments(OutcomeKind.Accepted, SettlementKind.Complete)]
    [Arguments(OutcomeKind.Released, SettlementKind.Release)]
    [Arguments(OutcomeKind.Modified, SettlementKind.Abandon)]
    [Arguments(OutcomeKind.Rejected, SettlementKind.DeadLetter)]
    public async Task Outcome_settles_in_its_transaction_and_the_answer_has_the_id(OutcomeKind kind, SettlementKind expected)
    {
        var receiver = _fixture.OpenReceiver();
        var transaction = _fixture.Begin();

        receiver.Endpoint.OnDisposition(7, LockToken.ToByteArray(), new DeliveryOutcome { Kind = kind, TransactionId = transaction.Id.Span });
        receiver.Endpoint.OnDisposition(8, LockToken.ToByteArray(), new DeliveryOutcome { Kind = kind });

        await Assert.That(_fixture.Queue.Settlements.Select(call => (call.Settlement.Kind, call.Transaction))).IsEquivalentTo(
            [(expected, transaction), (expected, null)]);
        await Assert.That(receiver.Link.Settlements.Select(item => (item.Outcome.Kind, Wire.Hex(item.Outcome.TransactionId)))).IsEquivalentTo(
            [(kind, Hex(transaction)), (kind, "")]);
    }

    [Test]
    [Arguments(BrokerErrorCode.TransactionRolledBack, "amqp:transaction:rollback")]
    [Arguments(BrokerErrorCode.TransactionTimeout, "amqp:transaction:timeout")]
    [Arguments(BrokerErrorCode.MessageLockLost, "com.microsoft:message-lock-lost")]
    [Arguments(BrokerErrorCode.NotAllowed, "amqp:not-allowed")]
    public async Task Refused_outcome_has_the_id_in_its_answer(BrokerErrorCode code, string condition)
    {
        var receiver = _fixture.OpenReceiver();
        var transaction = _fixture.Begin();
        _fixture.Queue.Error = new BrokerError(code);

        receiver.Endpoint.OnDisposition(
            7, LockToken.ToByteArray(), new DeliveryOutcome { Kind = OutcomeKind.Accepted, TransactionId = transaction.Id.Span });

        var outcome = receiver.Link.Settlements.Single().Outcome;
        await Assert.That(outcome.Error?.Condition).IsEqualTo(condition);
        await Assert.That(Wire.Hex(outcome.TransactionId)).IsEqualTo(Hex(transaction));
        await Assert.That(receiver.Link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Receiver_from_another_entity_is_refused_in_a_group_and_senders_are_not()
    {
        _fixture.OpenCoordinator(_session);
        _fixture.OpenSender(session: _session);

        var refusal = _fixture.GetRefusal(LinkDirection.Outgoing, "other", session: _session);

        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(refusal?.Description).Contains("via 'orders'");
        await Assert.That(_other.Consumers).IsEmpty();
        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "orders", session: _session)).IsNull();
        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "orders/$DeadLetterQueue", session: _session)).IsNull();
        await Assert.That(_fixture.GetRefusal(LinkDirection.Incoming, "other", session: _session)).IsNull();

        // Another session has its own rules.
        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "other")).IsNull();
    }

    [Test]
    [Arguments("missing")]
    [Arguments("disabled")]
    public async Task Refused_link_does_not_become_the_first_one_of_the_group(string address)
    {
        _fixture.Broker.Add(new FakeMessageEntity("disabled") { Error = new BrokerError(BrokerErrorCode.EntityDisabled) });
        _fixture.OpenCoordinator(_session);

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, address, session: _session)).IsNotNull();

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "orders", session: _session)).IsNull();
        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "other", session: _session)?.Condition).IsEqualTo("amqp:not-allowed");
    }

    [Test]
    public async Task Receiver_that_waits_for_a_session_is_the_first_one_of_the_group()
    {
        _fixture.Broker.Add(new FakeMessageEntity("sessions", sessions: new FakeSessionManager(new FakeTimeProvider())));
        _fixture.OpenCoordinator(_session);
        using var cancellation = new CancellationTokenSource();
        var waiting = _fixture.Resolver.AttachAsync(
            new AttachContext
            {
                Connection = _fixture.Client.Connection,
                SessionKey = _session,
                Link = new FakeAmqpLink(),
                Name = "waiting",
                Direction = LinkDirection.Outgoing,
                Address = "sessions",
                EncodedFilter = EntityLinkFixture.Map(("com.microsoft:session-filter", "40")),
            },
            cancellation.Token);
        await Assert.That(waiting.IsCompleted).IsFalse();

        await Assert.That(_fixture.GetRefusal(LinkDirection.Outgoing, "other", session: _session)?.Condition).IsEqualTo("amqp:not-allowed");

        await cancellation.CancelAsync();
        await Assert.That(async () => await waiting).Throws<OperationCanceledException>();
    }

    [Test]
    [Arguments(LinkDirection.Incoming)]
    [Arguments(LinkDirection.Outgoing)]
    public async Task Link_that_names_a_transfer_destination_is_not_supported(LinkDirection direction)
    {
        const string Property = "com.microsoft:transfer-destination-address";

        var refusal = _fixture.GetRefusal(direction, "orders", property: (Property, TestMessage.Text("other")));

        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-implemented");
        await Assert.That(refusal?.Description).Contains(Property);
        await Assert.That(_fixture.GetRefusal(direction, "orders", property: (Property, "40"))).IsNull();
    }

    private static string Hex(IBrokerTransaction transaction) => Wire.Hex(transaction.Id.Span);
}
