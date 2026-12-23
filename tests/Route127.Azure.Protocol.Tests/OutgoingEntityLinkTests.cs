using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Protocol.Tests;

public class OutgoingEntityLinkTests
{
    private static readonly Guid LockToken = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");

    private readonly EntityLinkFixture _fixture = new();

    private FakeConsumer Consumer => _fixture.Queue.Consumers.Single();

    [Test]
    [Arguments(0)]
    [Arguments(5_000)]
    public async Task A_delivery_has_the_lock_token_as_tag_and_the_whole_message(int annotationLength)
    {
        var receiver = _fixture.OpenReceiver();
        var delivery = CreateDelivery(annotationLength) with { LockToken = LockToken, LockedUntil = DateTimeOffset.UnixEpoch };

        await Assert.That(Consumer.Deliver(delivery)).IsTrue();

        var transfer = receiver.Link.Transfers.Single();
        await Assert.That(transfer.DeliveryTag).IsEquivalentTo(LockToken.ToByteArray());
        await Assert.That(transfer.Settled).IsFalse();

        // The broker still has the message and counts it.
        await Assert.That(transfer.CountsWhileQueued).IsFalse();
        await Assert.That(transfer.MessageFormat).IsEqualTo(0u);
        byte[] message = [.. transfer.Prefix, .. transfer.Payload.Span];
        var layout = SectionScanner.Scan(message);
        await Assert.That(TestMessage.Pairs(layout.MessageAnnotations.Slice(message))).Contains("x-opt-sequence-number=").And.Contains("x-opt-locked-until=");
        await Assert.That(Wire.Hex(layout.Body.Slice(message))).IsEqualTo(TestMessage.Data);
    }

    [Test]
    public async Task Receive_and_delete_sends_settled()
    {
        var receiver = _fixture.OpenReceiver(mode: SenderSettleMode.Settled);

        Consumer.Deliver(CreateDelivery());

        await Assert.That(receiver.Link.Transfers.Single().Settled).IsTrue();
    }

    [Test]
    public async Task Flow_and_drain_reach_the_consumer()
    {
        var receiver = _fixture.OpenReceiver(credit: 5);
        await Assert.That(Consumer.Credit).IsEqualTo(5u);
        await Assert.That(Consumer.IsDraining).IsFalse();

        receiver.Flow(3, drain: true);
        await Assert.That(Consumer.Credit).IsEqualTo(3u);
        await Assert.That(Consumer.IsDraining).IsTrue();

        Consumer.CompleteDrain();
        await Assert.That(receiver.Link.CompletedDrains).IsEqualTo(1);
    }

    [Test]
    public async Task A_full_link_blocks_the_consumer_until_it_is_writable()
    {
        var receiver = _fixture.OpenReceiver();
        receiver.Link.IsWritable = false;
        await Assert.That(Consumer.Deliver(CreateDelivery())).IsFalse();
        await Assert.That(Consumer.IsBlocked).IsTrue();

        receiver.Link.IsWritable = true;
        receiver.Endpoint.OnWritable();

        await Assert.That(Consumer.Deliver(CreateDelivery())).IsTrue();
    }

    // The link used its credit between the flow and the update of the consumer. The engine does not call OnWritable then.
    [Test]
    public async Task A_consumer_that_was_refused_for_lack_of_credit_continues_with_the_next_flow()
    {
        var receiver = _fixture.OpenReceiver(credit: 1);
        receiver.Link.Credit = 0;
        await Assert.That(Consumer.Deliver(CreateDelivery())).IsFalse();

        receiver.Flow(1);

        await Assert.That(Consumer.Deliver(CreateDelivery())).IsTrue();
    }

    [Test]
    public async Task The_end_of_the_link_closes_the_consumer_and_settles_nothing()
    {
        var receiver = _fixture.OpenReceiver();
        Consumer.Deliver(CreateDelivery() with { LockToken = LockToken });

        receiver.Endpoint.OnDetached();

        await Assert.That(Consumer.IsClosed).IsTrue();
        await Assert.That(_fixture.Queue.Settlements).IsEmpty();
    }

    [Test]
    public async Task A_consumer_that_the_broker_closed_detaches_the_link_with_the_reason()
    {
        var receiver = _fixture.OpenReceiver();

        Consumer.Sink.OnClosed(new BrokerError(BrokerErrorCode.EntityNotFound));

        await Assert.That(receiver.Link.DetachError?.Condition).IsEqualTo("amqp:not-found");
    }

    // The broker can call this from a timer, and tells other consumers after it.
    [Test]
    public async Task A_closed_consumer_detaches_the_link_also_without_memory_for_the_reason()
    {
        var receiver = _fixture.OpenReceiver();
        _fixture.Clock.OnNextRead = () => throw new OutOfMemoryException();

        Consumer.Sink.OnClosed(new BrokerError(BrokerErrorCode.EntityNotFound));

        await Assert.That(receiver.Link.DetachError?.Condition).IsEqualTo("amqp:internal-error");
    }

    [Test]
    [Arguments(OutcomeKind.Accepted, SettlementKind.Complete)]
    [Arguments(OutcomeKind.Released, SettlementKind.Release)]
    [Arguments(OutcomeKind.Modified, SettlementKind.Abandon)]
    [Arguments(OutcomeKind.Rejected, SettlementKind.DeadLetter)]
    public async Task Each_outcome_settles_the_message_and_is_repeated(OutcomeKind outcome, SettlementKind expected)
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome { Kind = outcome });

        await Assert.That(_fixture.Queue.Settlements.Single()).IsEqualTo(new RecordedMessageSettlement(LockToken, new Settlement(expected), null));
        var answer = receiver.Link.Settlements.Single();
        await Assert.That(answer.DeliveryId).IsEqualTo(7u);
        await Assert.That(answer.Outcome.Kind).IsEqualTo(outcome);
        await Assert.That(answer.Outcome.Error).IsNull();
    }

    [Test]
    public async Task Modified_outcome_that_is_undeliverable_here_defers_the_message_and_is_repeated()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome { Kind = OutcomeKind.Modified, UndeliverableHere = true });

        await Assert.That(_fixture.Queue.Settlements.Single())
            .IsEqualTo(new RecordedMessageSettlement(LockToken, new Settlement(SettlementKind.Defer), null));
        var answer = receiver.Link.Settlements.Single().Outcome;
        await Assert.That($"{answer.Kind} {answer.UndeliverableHere} {answer.Error?.Condition}").IsEqualTo("Modified True ");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task The_annotations_of_a_modified_outcome_change_application_properties(bool undeliverableHere)
    {
        var receiver = _fixture.OpenReceiver();

        // An int, a short and null.
        Dispose(receiver, new DeliveryOutcome
        {
            Kind = OutcomeKind.Modified,
            UndeliverableHere = undeliverableHere,
            EncodedInfo = EntityLinkFixture.Map(("a", "71 00 00 00 05"), ("b", "61 00 05"), ("c", "40")),
        });

        var changes = _fixture.Queue.Settlements.Single().Settlement.PropertiesToModify!;
        await Assert.That(changes.Select(change => $"{change.Name} {change.Value.Kind} {change.IsSystem} {change.IsRemoval}"))
            .IsEquivalentTo(["a Int32 False False", "b Encoded False False", "c Null False False"]);
    }

    [Test]
    public async Task The_info_of_a_rejected_outcome_has_the_reason_the_description_and_changes()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome
        {
            Kind = OutcomeKind.Rejected,
            Error = new AmqpErrorInfo("com.microsoft:dead-letter", "ignored"),
            EncodedInfo = EntityLinkFixture.Map(
                ("DeadLetterReason", TestMessage.Text("why")), ("other", TestMessage.Text("x")), ("DeadLetterErrorDescription", TestMessage.Text("how"))),
        });

        var settlement = _fixture.Queue.Settlements.Single().Settlement;
        await Assert.That(settlement.DeadLetterReason).IsEqualTo("why");
        await Assert.That(settlement.DeadLetterDescription).IsEqualTo("how");
        await Assert.That(settlement.PropertiesToModify!.Single().Name).IsEqualTo("other");
    }

    [Test]
    public async Task A_reason_that_is_not_text_keeps_its_type()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome
        {
            Kind = OutcomeKind.Rejected,
            EncodedInfo = EntityLinkFixture.Map(("DeadLetterReason", "71 00 00 00 05")),
        });

        var settlement = _fixture.Queue.Settlements.Single().Settlement;
        await Assert.That(settlement.DeadLetterReason).IsNull();
        await Assert.That(settlement.PropertiesToModify!.Single())
            .IsEqualTo(new PropertyChange("DeadLetterReason", false, false, PropertyValue.FromInt32(5)));
    }

    [Test]
    public async Task What_cannot_settle_a_message_is_rejected_and_logged()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome { Kind = OutcomeKind.Accepted, TransactionId = [1] });
        Dispose(receiver, new DeliveryOutcome { Kind = OutcomeKind.Modified, EncodedInfo = [0xc1, 0x03, 0x02, 0xa3, 0xff] });
        _fixture.Queue.Error = new BrokerError(BrokerErrorCode.MessageLockLost);
        Dispose(receiver, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        await Assert.That(receiver.Link.Settlements.Select(item => $"{item.Outcome.Kind} {item.Outcome.Error?.Condition}")).IsEquivalentTo(
        [
            "Rejected amqp:transaction:unknown-id", "Rejected com.microsoft:argument-error", "Rejected com.microsoft:message-lock-lost",
        ]);
        await Assert.That(_fixture.Queue.Settlements).IsEmpty();
        await Assert.That(receiver.Link.IsDetached).IsFalse();
        var entries = _fixture.Logger.GetTexts(LogLevel.Debug);
        await Assert.That(entries.Length).IsEqualTo(3);
        for (var i = 0; i < entries.Length; i++)
        {
            var description = receiver.Link.Settlements[i].Outcome.Error?.Description;
            await Assert.That(description).Contains(" TrackingId:");
            await Assert.That(entries[i]).Contains(description!);
        }
    }

    [Test]
    public async Task Settlement_is_logged_only_at_trace()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        var (level, text) = _fixture.Logger.Entries.Single();
        await Assert.That(level).IsEqualTo(LogLevel.Trace);
        await Assert.That(text).Contains(" of orders as Accepted.");
    }

    [Test]
    public async Task A_delivery_that_the_client_settles_without_an_outcome_keeps_its_lock()
    {
        var receiver = _fixture.OpenReceiver();

        Dispose(receiver, default);

        await Assert.That(_fixture.Queue.Settlements).IsEmpty();
        await Assert.That(receiver.Link.Settlements).IsEmpty();
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Debug).Single()).Contains("settled a message of orders without an outcome");
    }

    [Test]
    public async Task Delivering_does_not_allocate()
    {
        var link = new CountingLink();
        var context = new AttachContext
        {
            Connection = _fixture.Client.Connection, SessionKey = this, Link = link, Name = "link", Direction = LinkDirection.Outgoing,
        };
        var sink = new OutgoingEntityLink(
            _fixture.Queue, _fixture.Broker.Transactions, context, ReceiveMode.PeekLock, TimeProvider.System, _fixture.Logger);
        var delivery = CreateDelivery() with { LockToken = LockToken };
        sink.TryDeliver(delivery);

        var allocated = Allocations.Measure(() => sink.TryDeliver(delivery));

        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(link.Count).IsGreaterThan(1);
    }

    private static void Dispose(TestReceiver receiver, in DeliveryOutcome outcome) =>
        receiver.Endpoint.OnDisposition(7, LockToken.ToByteArray(), outcome);

    private static OutgoingDelivery CreateDelivery(int annotationLength = 0) => new()
    {
        Message = TestMessage.Decode(
            TestMessage.Annotations(("x-note", TestMessage.Text(new string('x', annotationLength)))), Wire.Bytes(TestMessage.Data)).Message,
        SequenceNumber = 1,
        EnqueuedTime = DateTimeOffset.UnixEpoch,
    };

    private sealed class CountingLink : IAmqpLink
    {
        public int Count { get; private set; }

        public bool TrySend(in LinkTransfer transfer)
        {
            Count++;
            return true;
        }

        public void Settle(uint deliveryId, in DeliveryOutcome outcome)
        {
        }

        public void GrantCredit(uint credit)
        {
        }

        public void CompleteDrain()
        {
        }

        public void Detach(AmqpErrorInfo? error)
        {
        }
    }
}
