using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>An empty queue on a clock that the test controls, with short forms of the calls that most tests make.</summary>
internal sealed class EntityFixture
{
    public static readonly TimeSpan LockDuration = TimeSpan.FromMinutes(1);

    public EntityFixture(int maxDeliveryCount = 10, IMessageRewriter? rewriter = null, IExpiryObserver? expiryObserver = null)
    {
        Rewriter = new FakeMessageRewriter(Properties);
        Timers = new RecordingTimers(Clock);
        Entity = CreateQueue(Timers, rewriter ?? Rewriter, maxDeliveryCount, expiryObserver);
    }

    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

    /// <summary>The timers of the queue and of its dead-letter subqueue. Each is created when its entity first locks or schedules a message, or stores one that expires.</summary>
    public RecordingTimers Timers { get; }

    public FakeMessagePropertyReaderFactory Properties { get; } = new();

    public FakeMessageRewriter Rewriter { get; }

    public MessageEntity Entity { get; }

    public MessageEntity DeadLetterQueue => Entity.DeadLetterQueue!;

    /// <summary>Creates a queue with its dead-letter subqueue, without a broker.</summary>
    public static MessageEntity CreateQueue(
        TimeProvider clock, IMessageRewriter rewriter, int maxDeliveryCount = 10, IExpiryObserver? expiryObserver = null)
    {
        var description = new QueueDescription("queue") { LockDuration = LockDuration, MaxDeliveryCount = maxDeliveryCount };
        var clocks = new BrokerClocks(clock, new FakeTimeProvider());

        return new MessageEntity(
            id: 1, "queue", EntityKind.Queue, new EntitySettings(EntityDefaults.Fill(description, maxMessageSizeInKilobytes: 256)),
            clocks, rewriter, CreateForwarding(clocks), EntityTimes.GetTicks(clock), TestSize.Create(), expiryObserver: expiryObserver);
    }

    /// <summary>Creates what an entity without a broker needs. It finds no destination, so such an entity cannot forward.</summary>
    public static Forwarding CreateForwarding(BrokerClocks clocks) =>
        new(new EntityRegistry(), new FakeMessagePropertyReaderFactory(), BrokerFixture.CreateRewriter(), clocks, new MemoryBudget(long.MaxValue),
            NullLogger.Instance);

    /// <summary>Changes the settings of the queue.</summary>
    public void Update(Func<QueueDescription, QueueDescription> change) =>
        Entity.Update(new EntitySettings(change((QueueDescription)Entity.Description)), EntityTimes.GetTicks(Clock)).Finish();

    public long Send(string body = "body") => Send(TestMessages.CreateText(body));

    public long Send(EncodedMessage message)
    {
        var result = Entity.Enqueue(message, default);
        return result.Error.IsSuccess ? result.SequenceNumber : throw new InvalidOperationException(result.Error.ToString());
    }

    public void SendMany(int count)
    {
        var message = TestMessages.CreateText();
        for (var i = 0; i < count; i++)
        {
            Send(message);
        }
    }

    public IConsumer AddConsumer(IDeliverySink sink, uint credit = 0, ReceiveMode mode = ReceiveMode.ReceiveAndDelete)
    {
        var consumer = Entity.AddConsumer(sink, new ConsumerOptions(mode)).Value!;
        if (credit > 0)
        {
            consumer.UpdateCredit(credit, drain: false);
        }

        return consumer;
    }

    /// <summary>Receives messages in peek-lock with a consumer that is closed afterwards. The messages stay locked.</summary>
    public OutgoingDelivery[] Lock(int max = 1, MessageEntity? entity = null)
    {
        var sink = new RecordingDeliverySink();
        var consumer = (entity ?? Entity).AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock)).Value!;
        consumer.UpdateCredit((uint)max, drain: false);
        consumer.Close();

        return [.. sink.Deliveries];
    }

    public BrokerErrorCode Settle(in OutgoingDelivery delivery, SettlementKind kind) => Settle(delivery, new Settlement(kind));

    public BrokerErrorCode Settle(in OutgoingDelivery delivery, in Settlement settlement) => Entity.Settle(delivery.LockToken, settlement).Code;

    /// <summary>Returns an application property of a message, or null when it has none with this name.</summary>
    public PropertyValue? GetProperty(EncodedMessage message, string name) =>
        Properties.Create(message).TryGetUser(name, out var value) ? value : null;

    public OutgoingDelivery[] Peek(long from = 0, int max = 100)
    {
        var destination = new OutgoingDelivery[max];
        var result = Entity.Peek(from, sessionId: null, destination);
        return result.IsSuccess ? destination[..result.Value] : throw new InvalidOperationException(result.Error.ToString());
    }
}

internal static class DeliveryExtensions
{
    public static long[] Numbers(this IEnumerable<OutgoingDelivery> deliveries) => [.. deliveries.Select(delivery => delivery.SequenceNumber)];

    public static long[] Numbers(this RecordingDeliverySink sink) => sink.Deliveries.Numbers();

    /// <summary>Returns the first message of an entity, whatever its state.</summary>
    public static OutgoingDelivery PeekOne(this MessageEntity entity)
    {
        var destination = new OutgoingDelivery[1];
        return entity.Peek(0, sessionId: null, destination).Value == 1 ? destination[0] : throw new InvalidOperationException("The entity is empty.");
    }

    /// <summary>The whole numbers from one to another, both included.</summary>
    public static long[] Range(long first, long last)
    {
        var numbers = new long[last - first + 1];
        for (var i = 0; i < numbers.Length; i++)
        {
            numbers[i] = first + i;
        }

        return numbers;
    }
}
