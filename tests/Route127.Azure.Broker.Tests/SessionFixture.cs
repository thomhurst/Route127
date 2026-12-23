using Microsoft.Extensions.Time.Testing;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>An empty queue that requires sessions, on two clocks that the test controls.</summary>
internal sealed class SessionFixture
{
    public static readonly TimeSpan LockDuration = TimeSpan.FromMinutes(1);
    public static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    public SessionFixture(int maxDeliveryCount = 10, TimeProvider? clock = null, IMessageRewriter? rewriter = null)
    {
        Timers = new RecordingTimers(clock ?? Clock);
        ConnectionTimers = new RecordingTimers(ConnectionClock);
        var description = new QueueDescription("queue")
        {
            LockDuration = LockDuration,
            MaxDeliveryCount = maxDeliveryCount,
            RequiresSession = true,
        };
        var clocks = new BrokerClocks(Timers, ConnectionTimers);
        Entity = new MessageEntity(
            id: 1, "queue", EntityKind.Queue, new EntitySettings(EntityDefaults.Fill(description, maxMessageSizeInKilobytes: 256)),
            clocks, rewriter ?? new FakeMessageRewriter(Properties), EntityFixture.CreateForwarding(clocks), EntityTimes.GetTicks(Timers),
            TestSize.Create());
        ConnectionTimers.ForgetCreated();
    }

    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

    public FakeTimeProvider ConnectionClock { get; } = new();

    public RecordingTimers Timers { get; }

    public RecordingTimers ConnectionTimers { get; }

    public FakeMessagePropertyReaderFactory Properties { get; } = new();

    public MessageEntity Entity { get; }

    public SessionManager Sessions => (SessionManager)Entity.Sessions!;

    public MessageEntity DeadLetterQueue => Entity.DeadLetterQueue!;

    public void Update(Func<QueueDescription, QueueDescription> change) =>
        Entity.Update(new EntitySettings(change((QueueDescription)Entity.Description)), EntityTimes.GetTicks(Clock)).Finish();

    public long Send(string? sessionId = "session", EncodedMessage? message = null)
    {
        var result = Entity.Enqueue(message ?? TestMessages.CreateText(), new SendOptions { SessionId = sessionId });
        return result.Error.IsSuccess ? result.SequenceNumber : throw new InvalidOperationException(result.Error.ToString());
    }

    public void SendMany(int count, string sessionId = "session")
    {
        var message = TestMessages.CreateText();
        for (var i = 0; i < count; i++)
        {
            Send(sessionId, message);
        }
    }

    /// <summary>Accepts a session that must be free at once. Null asks for the next available one.</summary>
    public ISessionLock Accept(string? sessionId = "session") => BrokerFixture.Require(TryAccept(sessionId));

    public BrokerResult<ISessionLock> TryAccept(string? sessionId = "session")
    {
        var accept = Sessions.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None);
        return accept.IsCompleted ? accept.GetAwaiter().GetResult() : throw new InvalidOperationException("The call waits.");
    }

    /// <summary>Starts to wait for the next available session.</summary>
    public Task<BrokerResult<ISessionLock>> StartAccept(CancellationToken ct = default) =>
        Sessions.AcceptAsync(null, Wait, ct).AsTask();

    public (RecordingDeliverySink Sink, IConsumer Consumer) Receive(
        ISessionLock session, uint credit, ReceiveMode mode = ReceiveMode.PeekLock)
    {
        var sink = new RecordingDeliverySink();
        var consumer = BrokerFixture.Require(Entity.AddConsumer(sink, new ConsumerOptions(mode, session)));
        consumer.UpdateCredit(credit, drain: false);

        return (sink, consumer);
    }

    public BrokerErrorCode Settle(in OutgoingDelivery delivery, SettlementKind kind = SettlementKind.Complete, string? sessionId = "session") =>
        Entity.Settle(delivery.LockToken, new Settlement(kind) { SessionId = sessionId }).Code;

    public OutgoingDelivery[] Peek(string? sessionId = null, long from = 0, int max = 100)
    {
        var destination = new OutgoingDelivery[max];
        return destination[..BrokerFixture.Require(Entity.Peek(from, sessionId, destination))];
    }

    public string[] List(DateTimeOffset? stateUpdatedAfter = null, int skip = 0, int top = 100) =>
        [.. BrokerFixture.Require(Sessions.List(stateUpdatedAfter, skip, top))];

    public PropertyValue? GetProperty(EncodedMessage message, string name) =>
        Properties.Create(message).TryGetUser(name, out var value) ? value : null;
}

/// <summary>A clock that a test sets, whose timers never ring.</summary>
internal sealed class SilentClock : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => Now;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => new SilentTimer();

    private sealed class SilentTimer : ITimer
    {
        public bool Change(TimeSpan dueTime, TimeSpan period) => true;

        public void Dispose()
        {
        }

        public ValueTask DisposeAsync() => default;
    }
}
