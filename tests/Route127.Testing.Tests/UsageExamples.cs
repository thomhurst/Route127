using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Testing.Tests;

/// <summary>
/// Shows that the contracts fit together in the four main flows. The nested classes are minimal versions of what the protocol
/// layer and the broker do. They are not the real implementations.
/// </summary>
public class UsageExamples
{
    private static readonly ConnectionInfo Connection = new("connection-1", null, IsTls: false, IsWebSocket: false);

    [Test]
    public async Task Receive_and_settle()
    {
        var broker = new FakeBroker();
        var queue = broker.Add(new FakeMessageEntity("queue"));
        var link = new FakeAmqpLink { Credit = 1 };
        var lockToken = Guid.NewGuid();
        var message = TestMessages.CreateText("hello");

        var attach = await new Resolver(broker).AttachAsync(CreateContext(link, "queue", LinkDirection.Outgoing), CancellationToken.None);
        attach.Outgoing!.OnFlow(credit: 1, drain: false);
        queue.Consumers.Single().Deliver(new OutgoingDelivery { Message = message, LockToken = lockToken, SequenceNumber = 1 });
        attach.Outgoing.OnDisposition(0, link.Transfers.Single().DeliveryTag, new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        await Assert.That(link.Transfers.Single().Payload).IsEqualTo(message.Bytes);
        await Assert.That(queue.Settlements.Single().LockToken).IsEqualTo(lockToken);
        await Assert.That(queue.Settlements.Single().Settlement.Kind).IsEqualTo(SettlementKind.Complete);
        await Assert.That(link.Settlements.Single().Outcome.Kind).IsEqualTo(OutcomeKind.Accepted);
    }

    [Test]
    public async Task Accept_the_next_session()
    {
        var sessions = new FakeSessionManager();
        var broker = new FakeBroker();
        var queue = broker.Add(new FakeMessageEntity("queue", sessions: sessions));

        var pending = new Resolver(broker)
            .AttachAsync(CreateContext(new FakeAmqpLink(), "queue", LinkDirection.Outgoing), CancellationToken.None).AsTask();
        var completedEarly = pending.IsCompleted;
        sessions.MakeAvailable("session-1");
        var attach = await pending;
        var lockedWhileAttached = await sessions.AcceptAsync("session-1", TimeSpan.Zero, CancellationToken.None);
        attach.Outgoing!.OnDetached();
        var lockedAfterwards = await sessions.AcceptAsync("session-1", TimeSpan.Zero, CancellationToken.None);

        await Assert.That(completedEarly).IsFalse();
        await Assert.That(queue.Consumers.Single().Options.Session!.SessionId).IsEqualTo("session-1");
        await Assert.That(queue.Consumers.Single().IsClosed).IsTrue();
        await Assert.That(lockedWhileAttached.Error.Code).IsEqualTo(BrokerErrorCode.SessionCannotBeLocked);
        await Assert.That(lockedAfterwards.IsSuccess).IsTrue();
    }

    [Test]
    public async Task Transactional_send_to_two_entities()
    {
        var broker = new FakeBroker();
        var first = broker.Add(new FakeMessageEntity("first"));
        var second = broker.Add(new FakeMessageEntity("second"));
        var resolver = new Resolver(broker);
        var firstLink = new FakeAmqpLink();
        var secondLink = new FakeAmqpLink();
        var toFirst = await resolver.AttachAsync(CreateContext(firstLink, "first", LinkDirection.Incoming), CancellationToken.None);
        var toSecond = await resolver.AttachAsync(CreateContext(secondLink, "second", LinkDirection.Incoming), CancellationToken.None);

        // The owner is the connection, so links of any AMQP session on it can take part.
        var transaction = broker.Transactions.Begin(Connection).Value!;
        toFirst.Incoming!.OnMessage(new IncomingDelivery { DeliveryId = 1, TransactionId = transaction.Id.Span, Payload = "a"u8 });
        toSecond.Incoming!.OnMessage(new IncomingDelivery { DeliveryId = 2, TransactionId = transaction.Id.Span, Payload = "b"u8 });
        var commit = broker.Transactions.Discharge(transaction, fail: false);
        toFirst.Incoming.OnMessage(new IncomingDelivery { DeliveryId = 3, TransactionId = transaction.Id.Span, Payload = "c"u8 });

        await Assert.That(commit.IsSuccess).IsTrue();
        await Assert.That(first.Enqueued.Single().Transaction).IsSameReferenceAs(transaction);
        await Assert.That(second.Enqueued.Single().Transaction).IsSameReferenceAs(transaction);
        await Assert.That(firstLink.Settlements.Select(item => item.Outcome.Kind)).IsEquivalentTo([OutcomeKind.Accepted, OutcomeKind.Rejected]);
        await Assert.That(secondLink.Settlements.Single().Outcome.Kind).IsEqualTo(OutcomeKind.Accepted);
    }

    [Test]
    public async Task Topic_publish_with_a_rule_action()
    {
        var properties = new FakeMessagePropertyReaderFactory();
        var rewriter = new FakeMessageRewriter(properties);
        var plain = new FakeMessageEntity("topic/subscriptions/plain", EntityKind.Subscription);
        var changed = new FakeMessageEntity("topic/subscriptions/changed", EntityKind.Subscription);
        var skipped = new FakeMessageEntity("topic/subscriptions/skipped", EntityKind.Subscription);
        var compiler = new FakeRuleCompiler(rule => new BrokerResult<IRuleEvaluator>(default, rule switch
        {
            { Action: not null } => FakeRuleEvaluator.MatchAll(
                new PropertyChange("Priority", IsSystem: false, IsRemoval: false, PropertyValue.FromString("high"))),
            { Filter: FalseFilter } => FakeRuleEvaluator.MatchNone(),
            _ => FakeRuleEvaluator.MatchAll(),
        }));
        (IMessageEntity Subscription, IRuleEvaluator Rule)[] subscriptions =
        [
            (plain, compiler.Compile(new RuleDescription("all", new TrueFilter())).Value!),
            (changed, compiler.Compile(new RuleDescription("action", new TrueFilter(), new RuleAction("SET Priority = 'high'"))).Value!),
            (skipped, compiler.Compile(new RuleDescription("none", new FalseFilter())).Value!),
        ];
        var message = TestMessages.CreateText("published");

        Publish(message, subscriptions, properties, rewriter);

        await Assert.That(plain.Enqueued.Single().Message).IsSameReferenceAs(message);
        await Assert.That(skipped.Enqueued).IsEmpty();
        var rewritten = changed.Enqueued.Single().Message;
        await Assert.That(properties.Create(rewritten).TryGetUser("Priority", out var priority)).IsTrue();
        await Assert.That(priority).IsEqualTo(PropertyValue.FromString("high"));
        await Assert.That(properties.Create(message).TryGetUser("Priority", out _)).IsFalse();
    }

    /// <summary>Evaluates and rewrites first, without locks, and then sends to one subscription after the other.</summary>
    private static void Publish(
        EncodedMessage message, (IMessageEntity Subscription, IRuleEvaluator Rule)[] subscriptions,
        IMessagePropertyReaderFactory readers, IMessageRewriter rewriter)
    {
        var reader = readers.Create(message);
        var matches = new List<(IMessageEntity Subscription, EncodedMessage Message)>();
        foreach (var (subscription, rule) in subscriptions)
        {
            var evaluation = rule.Evaluate(reader);
            if (evaluation.Outcome == RuleOutcome.Match)
            {
                matches.Add((subscription, evaluation.Changes is { } changes ? rewriter.Apply(message, changes).Value! : message));
            }
        }

        foreach (var (subscription, copy) in matches)
        {
            subscription.Enqueue(copy, default);
        }
    }

    private static AttachContext CreateContext(IAmqpLink link, string address, LinkDirection direction) => new()
    {
        Connection = Connection,
        SessionKey = new object(),
        Link = link,
        Name = $"link-to-{address}",
        Direction = direction,
        Address = address,
    };

    private static AmqpErrorInfo ToAmqpError(BrokerError error) => new("amqp:internal-error", error.Code.ToString());

    private sealed class Resolver(IBroker broker) : ILinkEndpointResolver
    {
        public async ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
        {
            if (context.Address is null || !broker.TryGetEntity(context.Address, out var entity))
            {
                return Refuse(new BrokerError(BrokerErrorCode.EntityNotFound));
            }

            if (context.Direction == LinkDirection.Incoming)
            {
                context.Link.GrantCredit(1000);
                return new LinkAttachResult { Incoming = new Sender(broker, entity, context) };
            }

            ISessionLock? session = null;
            if (entity.Sessions is { } sessions)
            {
                var accepted = await sessions.AcceptAsync(null, TimeSpan.FromMinutes(1), ct);
                if (!accepted.IsSuccess)
                {
                    return Refuse(accepted.Error);
                }

                session = accepted.Value;
            }

            var receiver = new Receiver(entity, context.Link, session);
            var error = receiver.Start();
            if (!error.IsSuccess)
            {
                session?.Release();
                return Refuse(error);
            }

            return new LinkAttachResult { Outgoing = receiver };
        }

        private static LinkAttachResult Refuse(BrokerError error) => new() { Refusal = ToAmqpError(error) };
    }

    private sealed class Sender(IBroker broker, IMessageEntity entity, AttachContext context) : IIncomingLink
    {
        public void OnMessage(in IncomingDelivery delivery)
        {
            IBrokerTransaction? transaction = null;
            if (!delivery.TransactionId.IsEmpty)
            {
                (var error, transaction) = broker.Transactions.Find(context.Connection, delivery.TransactionId);
                if (transaction is null)
                {
                    Settle(delivery.DeliveryId, error);
                    return;
                }
            }

            // The payload is valid only during this call. This is the one copy.
            var message = TestMessages.Create(body: delivery.Payload);
            Settle(delivery.DeliveryId, entity.Enqueue(message, default, transaction).Error);
        }

        public void OnDetached()
        {
        }

        private void Settle(uint deliveryId, BrokerError error) => context.Link.Settle(deliveryId, error.IsSuccess
            ? new DeliveryOutcome { Kind = OutcomeKind.Accepted }
            : new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = ToAmqpError(error) });
    }

    private sealed class Receiver(IMessageEntity entity, IAmqpLink link, ISessionLock? session) : IOutgoingLink, IDeliverySink
    {
        private IConsumer? _consumer;

        public BrokerError Start()
        {
            var result = entity.AddConsumer(this, new ConsumerOptions(ReceiveMode.PeekLock, session));
            _consumer = result.Value;

            return result.Error;
        }

        public void OnFlow(uint credit, bool drain) => _consumer!.UpdateCredit(credit, drain);

        public void OnWritable() => _consumer!.NotifyWritable();

        public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
        {
            var kind = outcome.Kind == OutcomeKind.Accepted ? SettlementKind.Complete : SettlementKind.Release;
            var error = entity.Settle(new Guid(deliveryTag), new Settlement(kind));
            link.Settle(deliveryId, error.IsSuccess
                ? new DeliveryOutcome { Kind = outcome.Kind }
                : new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = ToAmqpError(error) });
        }

        public void OnDetached()
        {
            _consumer!.Close();
            session?.Release();
        }

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Span<byte> tag = stackalloc byte[16];
            delivery.LockToken.TryWriteBytes(tag);

            return link.TrySend(new LinkTransfer { DeliveryTag = tag, Payload = delivery.Message.Bytes });
        }

        public void OnDrained() => link.CompleteDrain();

        public void OnClosed(BrokerError reason) => link.Detach(ToAmqpError(reason));
    }
}
