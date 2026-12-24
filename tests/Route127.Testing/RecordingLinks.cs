using System.Buffers;
using Route127.Amqp.Server;

namespace Route127.Testing;

/// <summary>An <see cref="IncomingDelivery"/> with copies of its spans.</summary>
public sealed record RecordedMessage(uint DeliveryId, uint MessageFormat, bool Settled, byte[] DeliveryTag, byte[] TransactionId, byte[] Payload);

/// <summary>A call to <see cref="IOutgoingLink.OnFlow"/>.</summary>
public sealed record RecordedFlow(uint Credit, bool Drain);

/// <summary>A call to <see cref="IOutgoingLink.OnDisposition"/>.</summary>
public sealed record RecordedDisposition(uint DeliveryId, byte[] DeliveryTag, RecordedOutcome Outcome);

/// <summary>Records what the engine passes to the endpoint of an incoming link.</summary>
public sealed class RecordingIncomingLink : IIncomingLink
{
    private readonly Recording<RecordedMessage> _messages = new();
    private int _detachedCalls;

    public IReadOnlyList<RecordedMessage> Messages => _messages.ToSnapshot();

    /// <summary>The number of <see cref="OnDetached"/> calls. A correct engine makes exactly one.</summary>
    public int DetachedCalls => Volatile.Read(ref _detachedCalls);

    public void OnMessage(in IncomingDelivery delivery) => _messages.Add(new RecordedMessage(
        delivery.DeliveryId, delivery.MessageFormat, delivery.Settled,
        delivery.DeliveryTag.ToArray(), delivery.TransactionId.ToArray(),
        delivery.Chunks is { } chunks ? chunks.Content.ToArray() : delivery.Payload.ToArray()));

    public void OnDetached() => Interlocked.Increment(ref _detachedCalls);
}

/// <summary>Records what the engine passes to the endpoint of an outgoing link.</summary>
public sealed class RecordingOutgoingLink : IOutgoingLink
{
    private readonly Recording<RecordedFlow> _flows = new();
    private readonly Recording<RecordedDisposition> _dispositions = new();
    private int _writableCalls;
    private int _detachedCalls;

    public IReadOnlyList<RecordedFlow> Flows => _flows.ToSnapshot();

    public IReadOnlyList<RecordedDisposition> Dispositions => _dispositions.ToSnapshot();

    public int WritableCalls => Volatile.Read(ref _writableCalls);

    /// <summary>The number of <see cref="OnDetached"/> calls. A correct engine makes exactly one.</summary>
    public int DetachedCalls => Volatile.Read(ref _detachedCalls);

    public void OnFlow(uint credit, bool drain) => _flows.Add(new RecordedFlow(credit, drain));

    public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome) =>
        _dispositions.Add(new RecordedDisposition(deliveryId, deliveryTag.ToArray(), RecordedOutcome.From(outcome)));

    public void OnWritable() => Interlocked.Increment(ref _writableCalls);

    public void OnDetached() => Interlocked.Increment(ref _detachedCalls);
}
